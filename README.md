# AegisOps — Distributed AWS Incident Triage & Self-Healing Agent

AegisOps is a fault-tolerant, event-driven catalog ingestion pipeline on **AWS** paired with a **stateful Agentic AI** that autonomously investigates Dead-Letter Queue (DLQ) failures, classifies root causes, and executes bounded remediations.

## Architecture

```mermaid
flowchart LR
    C[Client / Locust] -->|POST /events| API[FastAPI Service]
    API -->|Idempotency Check| DDB[(DynamoDB)]
    API -->|Enqueue| SQS[Amazon SQS Main Queue]
    SQS --> W[Worker + Circuit Breaker]
    W -->|Healthy| DDB
    W -->|Max Retries Exceeded| DLQ[SQS Dead-Letter Queue]
    W -->|Structured Logs| CW[CloudWatch Logs]
    DLQ --> AG[Stateful Triage Agent]
    AG -->|1. Cost Filter| RF[Deterministic Rule Pre-Filter]
    AG -->|2. Deep Reasoning| BR[Amazon Bedrock / Local Fallback]
    AG -->|Replay| SQS
    AG -->|Quarantine| S3[(Amazon S3)]
    AG -->|Low Confidence| HITL[Human-in-the-Loop Approval]
```

## Key Engineering Highlights
- **Distributed Systems Fundamentals:** DynamoDB idempotency keys prevent duplicate processing; SQS redrive policy routes persistent failures to a DLQ; a thread-safe `CLOSED -> OPEN -> HALF_OPEN` circuit breaker protects degraded dependencies.
- **Stateful Agentic AI (`Plan -> Inspect -> Verify -> Act`):** Scoped read/write tools (`query_logs_by_trace`, `get_item_state`, `inspect_dlq_message`, `replay_dlq_message`, `quarantine_malformed_payload`, `trip_circuit_breaker`) with least-privilege IAM ([infra/iam_least_privilege.json](infra/iam_least_privilege.json)).
- **LLM Cost & Latency Optimization:** A deterministic rule pre-filter resolves obvious transient timeouts and poison-pill decode errors in <1ms without invoking Amazon Bedrock.
- **Observability:** `/metrics` exposes `p50/p95/p99` triage latency, rule-prefilter hit rate, Bedrock token/cost estimates, circuit-breaker state, and queue depths.

## Quick Start

### 1. Local Mode (Zero AWS Setup)
```bash
uvicorn aegisops.api:app --reload
```

### 2. LocalStack Mode (Full AWS Emulation via Docker)
```bash
docker compose up --build
```

### 3. Run Tests
```bash
pytest -v
```

### 4. Run Load & Chaos Tests (Locust)
```bash
locust -f loadtest/locustfile.py --host http://localhost:8000
```
