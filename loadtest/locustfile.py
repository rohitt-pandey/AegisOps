"""Locust load & chaos test for AegisOps pipeline and agentic triage."""

import random
from uuid import uuid4

from locust import HttpUser, between, task


class AegisOpsUser(HttpUser):
    wait_time = between(0.1, 0.5)

    @task(6)
    def send_healthy_event(self) -> None:
        self.client.post(
            "/events",
            json={
                "idempotency_key": f"idem-{uuid4().hex[:12]}",
                "event_type": "catalog_upsert",
                "sku": f"SKU-{random.randint(100, 999)}",
                "payload": {"price": round(random.uniform(10.0, 200.0), 2)},
            },
        )

    @task(2)
    def send_synthetic_failure(self) -> None:
        mode = random.choice(["transient_timeout", "schema_drift", "hot_partition"])
        self.client.post(
            "/events",
            json={
                "idempotency_key": f"fail-{uuid4().hex[:12]}",
                "event_type": "catalog_upsert",
                "sku": f"SKU-{random.randint(100, 999)}",
                "payload": {"price": 29.99},
                "simulate_failure": mode,
            },
        )

    @task(1)
    def trigger_worker_and_triage(self) -> None:
        self.client.post("/worker/process?max_messages=10")
        self.client.post("/incidents/triage?max_messages=5")
