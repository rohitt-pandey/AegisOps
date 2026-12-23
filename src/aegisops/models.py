"""Domain models for events, incidents, agent state, and triage results."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import uuid4

from pydantic import BaseModel, Field


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


class EventType(str, Enum):
    CATALOG_UPSERT = "catalog_upsert"
    ORDER_CREATED = "order_created"
    INVENTORY_SYNC = "inventory_sync"


class ProcessingStatus(str, Enum):
    PENDING = "PENDING"
    PROCESSED = "PROCESSED"
    FAILED = "FAILED"
    DLQ = "DLQ"
    REPLAYED = "REPLAYED"
    QUARANTINED = "QUARANTINED"


class RootCauseCategory(str, Enum):
    TRANSIENT_TIMEOUT = "transient_timeout"
    SCHEMA_DRIFT = "schema_drift"
    HOT_PARTITION = "hot_partition"
    POISON_PILL = "poison_pill"
    UNKNOWN = "unknown"


class RemediationType(str, Enum):
    REPLAY_WITH_BACKOFF = "replay_with_backoff"
    QUARANTINE_TO_S3 = "quarantine_to_s3"
    TRIP_CIRCUIT_BREAKER = "trip_circuit_breaker"
    ESCALATE_HUMAN = "escalate_human"
    NO_OP = "no_op"


class IncidentStatus(str, Enum):
    OPEN = "OPEN"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    RESOLVED = "RESOLVED"
    ESCALATED = "ESCALATED"


class CatalogEvent(BaseModel):
    """Inbound catalog or order event."""

    event_id: str = Field(default_factory=lambda: str(uuid4()))
    trace_id: str = Field(default_factory=lambda: f"tr-{uuid4().hex[:12]}")
    idempotency_key: str
    event_type: EventType = EventType.CATALOG_UPSERT
    sku: str = "SKU-1001"
    payload: dict[str, Any] = Field(default_factory=dict)
    simulate_failure: str | None = None  # e.g., "transient_timeout", "schema_drift", "hot_partition"
    created_at: str = Field(default_factory=utc_now_iso)


class ToolCallRecord(BaseModel):
    """Audit record of a single scoped tool invocation by the agent."""

    step: int
    tool_name: str
    arguments: dict[str, Any]
    result_summary: str
    timestamp: str = Field(default_factory=utc_now_iso)


class AgentStepState(BaseModel):
    """Tracks the stateful Plan -> Inspect -> Verify -> Act loop."""

    phase: str = "PLAN"
    plan: list[str] = Field(default_factory=list)
    tool_calls: list[ToolCallRecord] = Field(default_factory=list)
    findings: dict[str, Any] = Field(default_factory=dict)
    used_rule_prefilter: bool = False
    bedrock_input_tokens: int = 0
    bedrock_output_tokens: int = 0


class IncidentRecord(BaseModel):
    """Incident created when a message lands in the DLQ or fails triage."""

    incident_id: str = Field(default_factory=lambda: f"inc-{uuid4().hex[:10]}")
    message_id: str
    trace_id: str
    idempotency_key: str
    root_cause: RootCauseCategory = RootCauseCategory.UNKNOWN
    confidence: float = 0.0
    recommended_action: RemediationType = RemediationType.NO_OP
    action_taken: RemediationType = RemediationType.NO_OP
    status: IncidentStatus = IncidentStatus.OPEN
    summary: str = ""
    triage_latency_ms: float = 0.0
    agent_state: AgentStepState = Field(default_factory=AgentStepState)
    created_at: str = Field(default_factory=utc_now_iso)
    updated_at: str = Field(default_factory=utc_now_iso)


class TriageResponse(BaseModel):
    """API response for an incident triage run."""

    incidents_processed: int
    incidents: list[IncidentRecord]
