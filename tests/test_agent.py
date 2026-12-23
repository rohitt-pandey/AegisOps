"""Tests for the stateful Agentic AI triage loop, rule pre-filter, remediation, and HITL gate."""

from aegisops.agent import TriageAgent
from aegisops.aws_clients import InMemoryAWSBackend
from aegisops.circuit_breaker import BreakerState, CircuitBreaker
from aegisops.config import Settings
from aegisops.metrics import MetricsRegistry
from aegisops.models import CatalogEvent, IncidentStatus, ProcessingStatus, RemediationType, RootCauseCategory
from aegisops.pipeline import EventPipeline
from aegisops.tools import AgentToolRegistry


def _setup(auto_approve_confidence: float = 0.80):
    settings = Settings(backend="memory", max_receive_count=2, auto_approve_confidence=auto_approve_confidence)
    aws = InMemoryAWSBackend(settings)
    breaker = CircuitBreaker(failure_threshold=5, recovery_seconds=30.0)
    metrics = MetricsRegistry()
    pipeline = EventPipeline(settings, aws, breaker, metrics)
    tools = AgentToolRegistry(settings, aws, breaker)
    agent = TriageAgent(settings, aws, tools, metrics)
    return settings, aws, breaker, metrics, pipeline, agent


def test_rule_prefilter_resolves_transient_timeout_and_replays() -> None:
    _, aws, _, metrics, pipeline, agent = _setup()
    ev = CatalogEvent(idempotency_key="timeout-1", sku="SKU-10", simulate_failure="transient_timeout")
    pipeline.ingest_event(ev)
    pipeline.process_batch()
    pipeline.process_batch()

    assert aws.queue_depth("aegisops-events-dlq") == 1
    incidents = agent.triage_dlq()
    assert len(incidents) == 1

    inc = incidents[0]
    assert inc.root_cause == RootCauseCategory.TRANSIENT_TIMEOUT
    assert inc.agent_state.used_rule_prefilter is True
    assert inc.action_taken == RemediationType.REPLAY_WITH_BACKOFF
    assert inc.status == IncidentStatus.RESOLVED
    assert len(inc.agent_state.tool_calls) == 4
    assert metrics.snapshot()["counters"]["triage_rule_prefilter_hits"] == 1


def test_schema_drift_quarantines_to_s3() -> None:
    _, aws, _, _, pipeline, agent = _setup()
    ev = CatalogEvent(idempotency_key="schema-1", sku="SKU-20", simulate_failure="schema_drift")
    pipeline.ingest_event(ev)
    pipeline.process_batch()
    pipeline.process_batch()

    incidents = agent.triage_dlq()
    assert len(incidents) == 1
    inc = incidents[0]
    assert inc.root_cause == RootCauseCategory.SCHEMA_DRIFT
    assert inc.action_taken == RemediationType.QUARANTINE_TO_S3
    assert inc.status == IncidentStatus.RESOLVED

    state = aws.get_state("event#schema-1")
    assert state is not None
    assert state["status"] == ProcessingStatus.QUARANTINED.value
    assert aws.get_s3_object(f"quarantine/{inc.message_id}.json") is not None


def test_hot_partition_trips_circuit_breaker() -> None:
    _, _, breaker, _, pipeline, agent = _setup()
    ev = CatalogEvent(idempotency_key="hot-1", sku="SKU-HOT", simulate_failure="hot_partition")
    pipeline.ingest_event(ev)
    pipeline.process_batch()
    pipeline.process_batch()

    incidents = agent.triage_dlq()
    assert incidents[0].root_cause == RootCauseCategory.HOT_PARTITION
    assert incidents[0].action_taken == RemediationType.TRIP_CIRCUIT_BREAKER
    assert breaker.state == BreakerState.OPEN


def test_low_confidence_gates_for_human_approval() -> None:
    _, _, _, _, pipeline, agent = _setup(auto_approve_confidence=0.99)
    ev = CatalogEvent(idempotency_key="hitl-1", sku="SKU-99", simulate_failure="schema_drift")
    pipeline.ingest_event(ev)
    pipeline.process_batch()
    pipeline.process_batch()

    incidents = agent.triage_dlq()
    inc = incidents[0]
    assert inc.status == IncidentStatus.AWAITING_APPROVAL
    assert inc.action_taken == RemediationType.NO_OP

    approved = agent.approve_incident(inc.incident_id)
    assert approved is not None
    assert approved.status == IncidentStatus.RESOLVED
    assert approved.action_taken == RemediationType.QUARANTINE_TO_S3
