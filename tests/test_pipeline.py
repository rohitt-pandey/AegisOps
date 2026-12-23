"""Unit and integration tests for the event pipeline, idempotency, DLQ routing, and circuit breaker."""

from aegisops.aws_clients import InMemoryAWSBackend
from aegisops.circuit_breaker import BreakerState, CircuitBreaker
from aegisops.config import Settings
from aegisops.metrics import MetricsRegistry
from aegisops.models import CatalogEvent, ProcessingStatus
from aegisops.pipeline import EventPipeline


def _make_pipeline(max_receive_count: int = 3) -> tuple[EventPipeline, InMemoryAWSBackend, CircuitBreaker]:
    settings = Settings(backend="memory", max_receive_count=max_receive_count)
    aws = InMemoryAWSBackend(settings)
    breaker = CircuitBreaker(failure_threshold=3, recovery_seconds=30.0)
    metrics = MetricsRegistry()
    return EventPipeline(settings, aws, breaker, metrics), aws, breaker


def test_idempotent_event_ingestion_skips_duplicate() -> None:
    pipeline, aws, _ = _make_pipeline()
    ev = CatalogEvent(idempotency_key="order-101", sku="SKU-1", payload={"price": 19.99})

    first = pipeline.ingest_event(ev)
    assert first["deduplicated"] is False
    pipeline.process_batch(max_messages=5)

    state = aws.get_state("event#order-101")
    assert state is not None
    assert state["status"] == ProcessingStatus.PROCESSED.value

    second = pipeline.ingest_event(ev)
    assert second["deduplicated"] is True
    assert aws.queue_depth(pipeline.settings.sqs_main_queue_name) == 0


def test_failed_event_routes_to_dlq_after_max_receive_count() -> None:
    pipeline, aws, breaker = _make_pipeline(max_receive_count=3)
    ev = CatalogEvent(
        idempotency_key="fail-202",
        sku="SKU-2",
        simulate_failure="transient_timeout",
    )
    pipeline.ingest_event(ev)

    for _ in range(3):
        pipeline.process_batch(max_messages=5)

    assert aws.queue_depth(pipeline.settings.sqs_dlq_name) == 1
    assert breaker.state == BreakerState.OPEN
    state = aws.get_state("event#fail-202")
    assert state is not None
    assert state["status"] == ProcessingStatus.DLQ.value
