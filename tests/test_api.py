"""End-to-end FastAPI tests for AegisOps endpoints."""

from fastapi.testclient import TestClient

from aegisops.api import create_app
from aegisops.config import Settings


def test_end_to_end_api_chaos_triage_and_metrics() -> None:
    app = create_app(Settings(backend="memory", max_receive_count=2))
    client = TestClient(app)

    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"

    # Inject synthetic failures via chaos endpoint
    chaos = client.post(
        "/chaos/inject",
        json={"failure_mode": "transient_timeout", "count": 2, "sku": "SKU-API-1"},
    )
    assert chaos.status_code == 200
    assert chaos.json()["dlq_depth"] == 2

    # Run agentic triage
    triage = client.post("/incidents/triage?max_messages=5")
    assert triage.status_code == 200
    body = triage.json()
    assert body["incidents_processed"] == 2

    # List persisted incidents
    listed = client.get("/incidents")
    assert listed.status_code == 200
    assert len(listed.json()) == 2

    # Check observability metrics
    metrics = client.get("/metrics")
    assert metrics.status_code == 200
    m = metrics.json()
    assert m["triage_latency_ms"]["count"] == 2
    assert m["counters"]["remediations_replayed"] == 2
