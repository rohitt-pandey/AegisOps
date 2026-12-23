"""Scoped, least-privilege tools exposed to the Agentic AI triage engine."""

from __future__ import annotations

import json
from typing import Any

from .aws_clients import AWSBackend, QueueMessage
from .circuit_breaker import CircuitBreaker
from .config import Settings
from .models import CatalogEvent, ProcessingStatus, utc_now_iso


class AgentToolRegistry:
    """Bounded toolset for inspecting AWS telemetry and executing safe remediations."""

    def __init__(
        self,
        settings: Settings,
        aws: AWSBackend,
        breaker: CircuitBreaker,
    ) -> None:
        self.settings = settings
        self.aws = aws
        self.breaker = breaker
        self._dlq_cache: dict[str, QueueMessage] = {}

    def register_dlq_message(self, msg: QueueMessage) -> None:
        self._dlq_cache[msg.message_id] = msg

    def query_logs_by_trace(self, trace_id: str) -> dict[str, Any]:
        """Read-only: Fetch structured CloudWatch logs for a trace_id."""
        logs = self.aws.query_logs(trace_id)
        return {
            "trace_id": trace_id,
            "log_count": len(logs),
            "entries": logs[-10:],
        }

    def get_item_state(self, idempotency_key: str) -> dict[str, Any]:
        """Read-only: Fetch DynamoDB processing state for an idempotency key."""
        state = self.aws.get_state(f"event#{idempotency_key}")
        return {"idempotency_key": idempotency_key, "found": state is not None, "state": state}

    def inspect_dlq_message(self, message_id: str) -> dict[str, Any]:
        """Read-only: Inspect a DLQ message's payload and receive count."""
        msg = self._dlq_cache.get(message_id)
        if not msg:
            return {"found": False, "message_id": message_id}
        try:
            body = json.loads(msg.body)
        except json.JSONDecodeError:
            body = {"raw": msg.body}
        return {
            "found": True,
            "message_id": message_id,
            "receive_count": msg.receive_count,
            "body": body,
        }

    def replay_dlq_message(self, message_id: str, backoff_seconds: int = 2) -> dict[str, Any]:
        """Bounded write: Replay a transient-failure DLQ message with idempotency check."""
        msg = self._dlq_cache.get(message_id)
        if not msg:
            return {"replayed": False, "reason": "message_not_found"}

        event = CatalogEvent.model_validate_json(msg.body)
        key = f"event#{event.idempotency_key}"
        state = self.aws.get_state(key) or {}
        if state.get("status") == ProcessingStatus.PROCESSED.value:
            self.aws.delete_message(self.settings.sqs_dlq_name, msg.receipt_handle)
            return {"replayed": False, "reason": "already_processed_idempotent_skip"}

        # Clear transient simulation flag on replay so recovery succeeds when downstream heals
        if event.simulate_failure in ("transient_timeout", "hot_partition"):
            event.simulate_failure = None

        new_msg_id = self.aws.send_message(
            self.settings.sqs_main_queue_name,
            event.model_dump_json(),
            delay_seconds=max(0, min(900, backoff_seconds)),
        )
        self.aws.delete_message(self.settings.sqs_dlq_name, msg.receipt_handle)
        self.aws.update_state(
            key,
            {"status": ProcessingStatus.REPLAYED.value, "updated_at": utc_now_iso()},
        )
        return {
            "replayed": True,
            "new_message_id": new_msg_id,
            "backoff_seconds": backoff_seconds,
        }

    def quarantine_malformed_payload(self, message_id: str, reason: str) -> dict[str, Any]:
        """Bounded write: Archive poison-pill/schema-drift payload to S3 and delete from DLQ."""
        msg = self._dlq_cache.get(message_id)
        if not msg:
            return {"quarantined": False, "reason": "message_not_found"}

        try:
            payload = json.loads(msg.body)
        except json.JSONDecodeError:
            payload = {"raw_body": msg.body}

        s3_key = f"quarantine/{message_id}.json"
        s3_uri = self.aws.put_s3_object(
            s3_key,
            {
                "message_id": message_id,
                "reason": reason,
                "quarantined_at": utc_now_iso(),
                "payload": payload,
            },
        )
        if isinstance(payload, dict) and payload.get("idempotency_key"):
            self.aws.update_state(
                f"event#{payload['idempotency_key']}",
                {
                    "status": ProcessingStatus.QUARANTINED.value,
                    "s3_uri": s3_uri,
                    "updated_at": utc_now_iso(),
                },
            )
        self.aws.delete_message(self.settings.sqs_dlq_name, msg.receipt_handle)
        return {"quarantined": True, "s3_uri": s3_uri}

    def trip_circuit_breaker(self, ttl_seconds: float = 30.0) -> dict[str, Any]:
        """Bounded write: Open circuit breaker to protect degraded downstream service."""
        self.breaker.force_open(ttl_seconds=ttl_seconds)
        return {"circuit_breaker_state": self.breaker.state.value, "ttl_seconds": ttl_seconds}

    @staticmethod
    def bedrock_tool_specs() -> list[dict[str, Any]]:
        """Return Amazon Bedrock Converse API tool specifications."""
        return [
            {
                "toolSpec": {
                    "name": "query_logs_by_trace",
                    "description": "Query CloudWatch Logs by trace_id to inspect error history.",
                    "inputSchema": {
                        "json": {
                            "type": "object",
                            "properties": {"trace_id": {"type": "string"}},
                            "required": ["trace_id"],
                        }
                    },
                }
            },
            {
                "toolSpec": {
                    "name": "get_item_state",
                    "description": "Fetch DynamoDB processing state for an idempotency_key.",
                    "inputSchema": {
                        "json": {
                            "type": "object",
                            "properties": {"idempotency_key": {"type": "string"}},
                            "required": ["idempotency_key"],
                        }
                    },
                }
            },
            {
                "toolSpec": {
                    "name": "inspect_dlq_message",
                    "description": "Inspect the failed DLQ message payload and receive count.",
                    "inputSchema": {
                        "json": {
                            "type": "object",
                            "properties": {"message_id": {"type": "string"}},
                            "required": ["message_id"],
                        }
                    },
                }
            },
        ]
