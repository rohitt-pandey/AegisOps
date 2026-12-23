"""Event-driven catalog/order ingestion pipeline with idempotency and DLQ routing."""

from __future__ import annotations

import json
import logging
from typing import Any

from .aws_clients import AWSBackend, InMemoryAWSBackend
from .circuit_breaker import CircuitBreaker
from .config import Settings
from .metrics import MetricsRegistry
from .models import CatalogEvent, ProcessingStatus, utc_now_iso

logger = logging.getLogger("aegisops.pipeline")


class EventPipeline:
    """Handles event ingestion into SQS, worker consumption, idempotency, and DLQ routing."""

    def __init__(
        self,
        settings: Settings,
        aws: AWSBackend,
        breaker: CircuitBreaker,
        metrics: MetricsRegistry,
    ) -> None:
        self.settings = settings
        self.aws = aws
        self.breaker = breaker
        self.metrics = metrics

    @staticmethod
    def _state_key(idempotency_key: str) -> str:
        return f"event#{idempotency_key}"

    def ingest_event(self, event: CatalogEvent) -> dict[str, Any]:
        """Persist idempotency record in DynamoDB and enqueue event to SQS."""
        key = self._state_key(event.idempotency_key)
        existing = self.aws.get_state(key)
        if existing and existing.get("status") == ProcessingStatus.PROCESSED.value:
            self.metrics.inc("events_deduplicated")
            self.aws.put_log(
                event.trace_id,
                "INFO",
                "Duplicate event skipped via DynamoDB idempotency key",
                {"idempotency_key": event.idempotency_key},
            )
            return {
                "accepted": True,
                "deduplicated": True,
                "event_id": existing.get("event_id", event.event_id),
                "trace_id": existing.get("trace_id", event.trace_id),
                "status": existing["status"],
            }

        self.aws.put_state(
            key,
            {
                "event_id": event.event_id,
                "trace_id": event.trace_id,
                "idempotency_key": event.idempotency_key,
                "sku": event.sku,
                "status": ProcessingStatus.PENDING.value,
                "attempts": 0,
                "updated_at": utc_now_iso(),
            },
            condition_absent=False,
        )
        msg_id = self.aws.send_message(self.settings.sqs_main_queue_name, event.model_dump_json())
        self.metrics.inc("events_ingested")
        self.aws.put_log(
            event.trace_id,
            "INFO",
            "Event enqueued to SQS main queue",
            {"message_id": msg_id, "sku": event.sku, "event_type": event.event_type.value},
        )
        return {
            "accepted": True,
            "deduplicated": False,
            "message_id": msg_id,
            "event_id": event.event_id,
            "trace_id": event.trace_id,
            "status": ProcessingStatus.PENDING.value,
        }

    def process_batch(self, max_messages: int = 10) -> dict[str, Any]:
        """Consume messages from SQS main queue, enforce circuit breaker, and route failures to DLQ."""
        messages = self.aws.receive_messages(self.settings.sqs_main_queue_name, max_messages=max_messages)
        results: list[dict[str, Any]] = []

        for msg in messages:
            event = CatalogEvent.model_validate_json(msg.body)
            key = self._state_key(event.idempotency_key)
            state = self.aws.get_state(key) or {}

            # Idempotency guard: never double-process an already completed event
            if state.get("status") == ProcessingStatus.PROCESSED.value:
                self.aws.delete_message(self.settings.sqs_main_queue_name, msg.receipt_handle)
                self.metrics.inc("events_deduplicated")
                results.append({"message_id": msg.message_id, "status": "DEDUPLICATED"})
                continue

            if not self.breaker.allow_request():
                self.metrics.inc("events_circuit_open_rejected")
                self.aws.put_log(
                    event.trace_id,
                    "WARN",
                    "Circuit breaker OPEN; deferring event processing",
                    {"idempotency_key": event.idempotency_key},
                )
                outcome = self._handle_failure(
                    msg.receipt_handle,
                    event,
                    "circuit_breaker_open: downstream dependency unavailable",
                )
                results.append({"message_id": msg.message_id, "status": outcome})
                continue

            failure_reason = self._execute_business_logic(event)
            if failure_reason is None:
                self.breaker.record_success()
                self.aws.delete_message(self.settings.sqs_main_queue_name, msg.receipt_handle)
                self.aws.update_state(
                    key,
                    {
                        "status": ProcessingStatus.PROCESSED.value,
                        "attempts": int(state.get("attempts", 0)) + 1,
                        "updated_at": utc_now_iso(),
                    },
                )
                self.metrics.inc("events_processed")
                self.aws.put_log(
                    event.trace_id,
                    "INFO",
                    "Event processed successfully",
                    {"sku": event.sku, "idempotency_key": event.idempotency_key},
                )
                results.append({"message_id": msg.message_id, "status": "PROCESSED"})
            else:
                self.breaker.record_failure()
                self.aws.update_state(
                    key,
                    {
                        "status": ProcessingStatus.FAILED.value,
                        "last_error": failure_reason,
                        "attempts": int(state.get("attempts", 0)) + 1,
                        "updated_at": utc_now_iso(),
                    },
                )
                outcome = self._handle_failure(msg.receipt_handle, event, failure_reason)
                results.append({"message_id": msg.message_id, "status": outcome, "error": failure_reason})

        return {"batch_size": len(messages), "results": results}

    def _execute_business_logic(self, event: CatalogEvent) -> str | None:
        """Simulate catalog/order processing and deterministic/synthetic failure modes."""
        if event.simulate_failure == "transient_timeout":
            return "TimeoutError: downstream catalog index timed out after 2000ms"
        if event.simulate_failure == "schema_drift":
            return "ValidationError: missing required field 'currency' in catalog payload"
        if event.simulate_failure == "hot_partition":
            return "ProvisionedThroughputExceededException: DynamoDB hot partition throttling on SKU"
        if event.simulate_failure == "poison_pill":
            return "DecodeError: corrupted UTF-8 / malformed JSON payload structure"

        # Validate basic payload contract
        if event.event_type.value == "catalog_upsert" and "price" in event.payload:
            try:
                if float(event.payload["price"]) < 0:
                    return "ValidationError: negative price is invalid"
            except (TypeError, ValueError):
                return "ValidationError: non-numeric price field"

        return None

    def _handle_failure(self, receipt_handle: str, event: CatalogEvent, reason: str) -> str:
        self.aws.put_log(
            event.trace_id,
            "ERROR",
            f"Processing failed: {reason}",
            {"idempotency_key": event.idempotency_key, "sku": event.sku},
        )
        self.metrics.inc("events_failed")

        if isinstance(self.aws, InMemoryAWSBackend):
            outcome = self.aws.requeue_or_dlq(receipt_handle, self.settings.max_receive_count)
            if outcome == "dlq":
                self.aws.update_state(
                    self._state_key(event.idempotency_key),
                    {"status": ProcessingStatus.DLQ.value, "updated_at": utc_now_iso()},
                )
                self.metrics.inc("events_routed_to_dlq")
                self.aws.put_log(
                    event.trace_id,
                    "ERROR",
                    "Max receive count exceeded; message routed to SQS DLQ",
                    {"idempotency_key": event.idempotency_key},
                )
            return outcome.upper()

        # In real SQS, leaving the message un-deleted lets SQS redrive it after maxReceiveCount
        return "FAILED_REDRIVE_PENDING"
