"""Unified AWS client abstraction supporting in-memory mode and boto3 (LocalStack / AWS)."""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Protocol
from uuid import uuid4

import boto3

from .config import Settings


@dataclass
class QueueMessage:
    """Normalized SQS message representation."""

    message_id: str
    receipt_handle: str
    body: str
    attributes: dict[str, str] = field(default_factory=dict)
    receive_count: int = 1


class AWSBackend(Protocol):
    """Protocol implemented by both InMemoryAWSBackend and Boto3AWSBackend."""

    def send_message(self, queue_name: str, body: str, delay_seconds: int = 0) -> str: ...
    def receive_messages(self, queue_name: str, max_messages: int = 10) -> list[QueueMessage]: ...
    def delete_message(self, queue_name: str, receipt_handle: str) -> None: ...
    def queue_depth(self, queue_name: str) -> int: ...

    def put_state(self, key: str, item: dict[str, Any], condition_absent: bool = False) -> bool: ...
    def get_state(self, key: str) -> dict[str, Any] | None: ...
    def update_state(self, key: str, updates: dict[str, Any]) -> dict[str, Any] | None: ...
    def list_states(self, prefix: str = "") -> list[dict[str, Any]]: ...

    def put_s3_object(self, key: str, data: dict[str, Any]) -> str: ...
    def get_s3_object(self, key: str) -> dict[str, Any] | None: ...

    def put_log(self, trace_id: str, level: str, message: str, extra: dict[str, Any] | None = None) -> None: ...
    def query_logs(self, trace_id: str) -> list[dict[str, Any]]: ...


class InMemoryAWSBackend:
    """Deterministic in-memory AWS simulator for fast local execution and pytest."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._lock = threading.Lock()
        self._queues: dict[str, list[dict[str, Any]]] = {
            settings.sqs_main_queue_name: [],
            settings.sqs_dlq_name: [],
        }
        self._inflight: dict[str, dict[str, Any]] = {}
        self._ddb: dict[str, dict[str, Any]] = {}
        self._s3: dict[str, str] = {}
        self._logs: list[dict[str, Any]] = []

    def send_message(self, queue_name: str, body: str, delay_seconds: int = 0) -> str:
        with self._lock:
            msg_id = str(uuid4())
            self._queues.setdefault(queue_name, []).append(
                {
                    "message_id": msg_id,
                    "body": body,
                    "receive_count": 0,
                    "available_at": time.monotonic() + delay_seconds if delay_seconds > 0 else 0.0,
                }
            )
            return msg_id

    def receive_messages(self, queue_name: str, max_messages: int = 10) -> list[QueueMessage]:
        with self._lock:
            queue = self._queues.setdefault(queue_name, [])
            now = time.monotonic()
            ready: list[QueueMessage] = []
            remaining: list[dict[str, Any]] = []
            for item in queue:
                if len(ready) < max_messages and (item["available_at"] == 0.0 or item["available_at"] <= now):
                    item["receive_count"] += 1
                    receipt = f"rcpt-{uuid4().hex[:12]}"
                    self._inflight[receipt] = {"queue": queue_name, "item": item}
                    ready.append(
                        QueueMessage(
                            message_id=item["message_id"],
                            receipt_handle=receipt,
                            body=item["body"],
                            receive_count=item["receive_count"],
                        )
                    )
                else:
                    remaining.append(item)
            self._queues[queue_name] = remaining
            return ready

    def delete_message(self, queue_name: str, receipt_handle: str) -> None:
        with self._lock:
            self._inflight.pop(receipt_handle, None)

    def requeue_or_dlq(self, receipt_handle: str, max_receive_count: int) -> str:
        """Simulates SQS visibility timeout expiry and redrive policy to DLQ."""
        with self._lock:
            entry = self._inflight.pop(receipt_handle, None)
            if not entry:
                return "missing"
            item = entry["item"]
            if item["receive_count"] >= max_receive_count:
                self._queues.setdefault(self.settings.sqs_dlq_name, []).append(
                    {
                        "message_id": item["message_id"],
                        "body": item["body"],
                        "receive_count": item["receive_count"],
                        "available_at": 0.0,
                    }
                )
                return "dlq"
            self._queues.setdefault(entry["queue"], []).append(item)
            return "requeued"

    def queue_depth(self, queue_name: str) -> int:
        with self._lock:
            return len(self._queues.get(queue_name, []))

    def put_state(self, key: str, item: dict[str, Any], condition_absent: bool = False) -> bool:
        with self._lock:
            if condition_absent and key in self._ddb:
                return False
            self._ddb[key] = dict(item)
            return True

    def get_state(self, key: str) -> dict[str, Any] | None:
        with self._lock:
            item = self._ddb.get(key)
            return dict(item) if item is not None else None

    def update_state(self, key: str, updates: dict[str, Any]) -> dict[str, Any] | None:
        with self._lock:
            if key not in self._ddb:
                return None
            self._ddb[key].update(updates)
            return dict(self._ddb[key])

    def list_states(self, prefix: str = "") -> list[dict[str, Any]]:
        with self._lock:
            return [dict(v) for k, v in self._ddb.items() if k.startswith(prefix)]

    def put_s3_object(self, key: str, data: dict[str, Any]) -> str:
        with self._lock:
            self._s3[key] = json.dumps(data, indent=2)
            return f"s3://{self.settings.s3_bucket_name}/{key}"

    def get_s3_object(self, key: str) -> dict[str, Any] | None:
        with self._lock:
            raw = self._s3.get(key)
            return json.loads(raw) if raw else None

    def put_log(self, trace_id: str, level: str, message: str, extra: dict[str, Any] | None = None) -> None:
        with self._lock:
            self._logs.append(
                {
                    "timestamp": time.time(),
                    "trace_id": trace_id,
                    "level": level,
                    "message": message,
                    "extra": extra or {},
                }
            )

    def query_logs(self, trace_id: str) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(entry) for entry in self._logs if entry["trace_id"] == trace_id]


class Boto3AWSBackend:
    """Real AWS / LocalStack backend via boto3."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        kwargs: dict[str, Any] = {"region_name": settings.aws_region}
        if settings.aws_endpoint_url:
            kwargs["endpoint_url"] = settings.aws_endpoint_url
        self._sqs = boto3.client("sqs", **kwargs)
        self._ddb = boto3.resource("dynamodb", **kwargs)
        self._s3 = boto3.client("s3", **kwargs)
        self._logs = boto3.client("logs", **kwargs)
        self._queue_urls: dict[str, str] = {}

    def _get_queue_url(self, queue_name: str) -> str:
        if queue_name not in self._queue_urls:
            resp = self._sqs.get_queue_url(QueueName=queue_name)
            self._queue_urls[queue_name] = resp["QueueUrl"]
        return self._queue_urls[queue_name]

    def send_message(self, queue_name: str, body: str, delay_seconds: int = 0) -> str:
        url = self._get_queue_url(queue_name)
        resp = self._sqs.send_message(
            QueueUrl=url, MessageBody=body, DelaySeconds=min(900, max(0, delay_seconds))
        )
        return resp["MessageId"]

    def receive_messages(self, queue_name: str, max_messages: int = 10) -> list[QueueMessage]:
        url = self._get_queue_url(queue_name)
        resp = self._sqs.receive_message(
            QueueUrl=url,
            MaxNumberOfMessages=min(10, max_messages),
            AttributeNames=["ApproximateReceiveCount"],
            WaitTimeSeconds=0,
        )
        out: list[QueueMessage] = []
        for m in resp.get("Messages", []):
            attrs = m.get("Attributes", {})
            out.append(
                QueueMessage(
                    message_id=m["MessageId"],
                    receipt_handle=m["ReceiptHandle"],
                    body=m["Body"],
                    attributes=attrs,
                    receive_count=int(attrs.get("ApproximateReceiveCount", "1")),
                )
            )
        return out

    def delete_message(self, queue_name: str, receipt_handle: str) -> None:
        url = self._get_queue_url(queue_name)
        self._sqs.delete_message(QueueUrl=url, ReceiptHandle=receipt_handle)

    def queue_depth(self, queue_name: str) -> int:
        url = self._get_queue_url(queue_name)
        resp = self._sqs.get_queue_attributes(
            QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages"]
        )
        return int(resp["Attributes"].get("ApproximateNumberOfMessages", "0"))

    def put_state(self, key: str, item: dict[str, Any], condition_absent: bool = False) -> bool:
        table = self._ddb.Table(self.settings.dynamodb_table_name)
        record = {"pk": key, **item}
        if condition_absent:
            try:
                table.put_item(Item=record, ConditionExpression="attribute_not_exists(pk)")
                return True
            except self._ddb.meta.client.exceptions.ConditionalCheckFailedException:
                return False
        table.put_item(Item=record)
        return True

    def get_state(self, key: str) -> dict[str, Any] | None:
        table = self._ddb.Table(self.settings.dynamodb_table_name)
        resp = table.get_item(Key={"pk": key})
        return resp.get("Item")

    def update_state(self, key: str, updates: dict[str, Any]) -> dict[str, Any] | None:
        existing = self.get_state(key)
        if existing is None:
            return None
        existing.update(updates)
        self.put_state(key, existing, condition_absent=False)
        return existing

    def list_states(self, prefix: str = "") -> list[dict[str, Any]]:
        table = self._ddb.Table(self.settings.dynamodb_table_name)
        resp = table.scan()
        items = resp.get("Items", [])
        if not prefix:
            return items
        return [i for i in items if str(i.get("pk", "")).startswith(prefix)]

    def put_s3_object(self, key: str, data: dict[str, Any]) -> str:
        self._s3.put_object(
            Bucket=self.settings.s3_bucket_name,
            Key=key,
            Body=json.dumps(data, indent=2).encode("utf-8"),
            ContentType="application/json",
        )
        return f"s3://{self.settings.s3_bucket_name}/{key}"

    def get_s3_object(self, key: str) -> dict[str, Any] | None:
        try:
            resp = self._s3.get_object(Bucket=self.settings.s3_bucket_name, Key=key)
            return json.loads(resp["Body"].read().decode("utf-8"))
        except Exception:
            return None

    def put_log(self, trace_id: str, level: str, message: str, extra: dict[str, Any] | None = None) -> None:
        stream = f"trace-{trace_id}"
        try:
            self._logs.create_log_stream(
                logGroupName=self.settings.cloudwatch_log_group, logStreamName=stream
            )
        except Exception:
            pass
        payload = json.dumps({"trace_id": trace_id, "level": level, "message": message, "extra": extra or {}})
        try:
            self._logs.put_log_events(
                logGroupName=self.settings.cloudwatch_log_group,
                logStreamName=stream,
                logEvents=[{"timestamp": int(time.time() * 1000), "message": payload}],
            )
        except Exception:
            pass

    def query_logs(self, trace_id: str) -> list[dict[str, Any]]:
        try:
            resp = self._logs.get_log_events(
                logGroupName=self.settings.cloudwatch_log_group,
                logStreamName=f"trace-{trace_id}",
                limit=50,
            )
            return [json.loads(e["message"]) for e in resp.get("events", [])]
        except Exception:
            return []


def create_aws_backend(settings: Settings) -> AWSBackend:
    """Instantiate either the in-memory backend or boto3 backend."""
    if settings.backend == "aws":
        return Boto3AWSBackend(settings)
    return InMemoryAWSBackend(settings)
