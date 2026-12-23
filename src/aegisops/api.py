"""FastAPI application for AegisOps pipeline, agentic triage, and observability."""

from __future__ import annotations

import logging
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from .agent import TriageAgent
from .aws_clients import AWSBackend, create_aws_backend
from .circuit_breaker import CircuitBreaker
from .config import Settings, get_settings
from .metrics import MetricsRegistry
from .models import CatalogEvent, IncidentRecord, TriageResponse
from .pipeline import EventPipeline
from .tools import AgentToolRegistry

logging.basicConfig(
    level=logging.INFO,
    format='{"time":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}',
)


class ChaosRequest(BaseModel):
    failure_mode: str = "transient_timeout"
    count: int = 3
    sku: str = "SKU-CHAOS-99"


class AppContainer:
    """Holds wired application services."""

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()
        self.aws: AWSBackend = create_aws_backend(self.settings)
        self.breaker = CircuitBreaker(
            failure_threshold=self.settings.circuit_breaker_failure_threshold,
            recovery_seconds=self.settings.circuit_breaker_recovery_seconds,
        )
        self.metrics = MetricsRegistry()
        self.pipeline = EventPipeline(self.settings, self.aws, self.breaker, self.metrics)
        self.tools = AgentToolRegistry(self.settings, self.aws, self.breaker)
        self.agent = TriageAgent(self.settings, self.aws, self.tools, self.metrics)


def create_app(settings: Settings | None = None) -> FastAPI:
    container = AppContainer(settings=settings)
    app = FastAPI(
        title="AegisOps",
        description="Distributed Event-Driven Incident Triage & Self-Healing Agent on AWS",
        version="0.1.0",
    )
    app.state.container = container

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "backend": container.settings.backend,
            "use_bedrock": container.settings.use_bedrock,
            "circuit_breaker": container.breaker.snapshot(),
            "queues": {
                "main_depth": container.aws.queue_depth(container.settings.sqs_main_queue_name),
                "dlq_depth": container.aws.queue_depth(container.settings.sqs_dlq_name),
            },
        }

    @app.post("/events")
    def ingest_event(event: CatalogEvent) -> dict[str, Any]:
        return container.pipeline.ingest_event(event)

    @app.post("/worker/process")
    def process_worker(max_messages: int = 10) -> dict[str, Any]:
        return container.pipeline.process_batch(max_messages=max_messages)

    @app.post("/incidents/triage", response_model=TriageResponse)
    def triage_incidents(max_messages: int = 10) -> TriageResponse:
        incidents = container.agent.triage_dlq(max_messages=max_messages)
        return TriageResponse(incidents_processed=len(incidents), incidents=incidents)

    @app.get("/incidents", response_model=list[IncidentRecord])
    def list_incidents() -> list[IncidentRecord]:
        items = container.aws.list_states(prefix="incident#")
        return [IncidentRecord.model_validate(item) for item in items]

    @app.post("/incidents/{incident_id}/approve", response_model=IncidentRecord)
    def approve_incident(incident_id: str) -> IncidentRecord:
        incident = container.agent.approve_incident(incident_id)
        if incident is None:
            raise HTTPException(status_code=404, detail="Incident not found")
        return incident

    @app.post("/chaos/inject")
    def inject_chaos(req: ChaosRequest) -> dict[str, Any]:
        """Inject synthetic failures and drive them into the DLQ for testing."""
        injected = []
        for idx in range(req.count):
            ev = CatalogEvent(
                idempotency_key=f"chaos-{req.failure_mode}-{idx}-{id(req)}",
                sku=req.sku,
                payload={"price": 49.99},
                simulate_failure=req.failure_mode,
            )
            container.pipeline.ingest_event(ev)
            injected.append(ev.trace_id)

        # Drive retries until max_receive_count routes messages to DLQ
        for _ in range(container.settings.max_receive_count):
            container.pipeline.process_batch(max_messages=req.count + 5)

        return {
            "injected_count": req.count,
            "failure_mode": req.failure_mode,
            "trace_ids": injected,
            "dlq_depth": container.aws.queue_depth(container.settings.sqs_dlq_name),
        }

    @app.get("/metrics")
    def metrics() -> dict[str, Any]:
        snap = container.metrics.snapshot()
        snap["circuit_breaker"] = container.breaker.snapshot()
        snap["queues"] = {
            "main_depth": container.aws.queue_depth(container.settings.sqs_main_queue_name),
            "dlq_depth": container.aws.queue_depth(container.settings.sqs_dlq_name),
        }
        return snap

    return app


app = create_app()
