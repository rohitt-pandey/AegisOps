"""Stateful Agentic AI triage engine: Plan -> Inspect -> Verify -> Act."""

from __future__ import annotations

import json
import time
from typing import Any

import boto3

from .aws_clients import AWSBackend, QueueMessage
from .config import Settings
from .metrics import MetricsRegistry
from .models import (
    AgentStepState,
    CatalogEvent,
    IncidentRecord,
    IncidentStatus,
    RemediationType,
    RootCauseCategory,
    ToolCallRecord,
    utc_now_iso,
)
from .tools import AgentToolRegistry


class TriageAgent:
    """Autonomous incident triage agent with deterministic pre-filter and Bedrock/local reasoning."""

    def __init__(
        self,
        settings: Settings,
        aws: AWSBackend,
        tools: AgentToolRegistry,
        metrics: MetricsRegistry,
    ) -> None:
        self.settings = settings
        self.aws = aws
        self.tools = tools
        self.metrics = metrics

    def triage_dlq(self, max_messages: int = 10) -> list[IncidentRecord]:
        """Pull failed messages from SQS DLQ and run the stateful triage loop on each."""
        dlq_messages = self.aws.receive_messages(self.settings.sqs_dlq_name, max_messages=max_messages)
        incidents: list[IncidentRecord] = []
        for msg in dlq_messages:
            self.tools.register_dlq_message(msg)
            incident = self._run_triage_loop(msg)
            self.aws.put_state(f"incident#{incident.incident_id}", incident.model_dump())
            incidents.append(incident)
        return incidents

    def approve_incident(self, incident_id: str) -> IncidentRecord | None:
        """Human-in-the-loop approval for queued high-risk remediations."""
        raw = self.aws.get_state(f"incident#{incident_id}")
        if not raw:
            return None
        incident = IncidentRecord.model_validate(raw)
        if incident.status != IncidentStatus.AWAITING_APPROVAL:
            return incident

        if incident.recommended_action == RemediationType.QUARANTINE_TO_S3:
            self.tools.quarantine_malformed_payload(incident.message_id, incident.summary)
        elif incident.recommended_action == RemediationType.REPLAY_WITH_BACKOFF:
            self.tools.replay_dlq_message(incident.message_id, backoff_seconds=4)
        elif incident.recommended_action == RemediationType.TRIP_CIRCUIT_BREAKER:
            self.tools.trip_circuit_breaker(ttl_seconds=30.0)

        incident.action_taken = incident.recommended_action
        incident.status = IncidentStatus.RESOLVED
        incident.updated_at = utc_now_iso()
        self.aws.put_state(f"incident#{incident.incident_id}", incident.model_dump())
        self.metrics.inc("incidents_human_approved")
        return incident

    def _run_triage_loop(self, msg: QueueMessage) -> IncidentRecord:
        start = time.perf_counter()
        event = CatalogEvent.model_validate_json(msg.body)
        state = AgentStepState(
            phase="PLAN",
            plan=[
                "1. Run deterministic rule pre-filter to minimize LLM token cost",
                "2. Inspect CloudWatch logs, DynamoDB state, and DLQ payload",
                "3. Verify root cause category and confidence score",
                "4. Execute bounded remediation or gate for human approval",
            ],
        )

        # Phase 1 & 2: Inspect via scoped tools
        state.phase = "INSPECT"
        logs_res = self._call_tool(state, 1, "query_logs_by_trace", {"trace_id": event.trace_id})
        ddb_res = self._call_tool(state, 2, "get_item_state", {"idempotency_key": event.idempotency_key})
        dlq_res = self._call_tool(state, 3, "inspect_dlq_message", {"message_id": msg.message_id})
        state.findings = {"logs": logs_res, "ddb_state": ddb_res, "dlq": dlq_res}

        # Cost/Latency Optimization: Rule-based pre-filter before invoking Bedrock
        classification = self._rule_prefilter(logs_res)
        if classification is not None:
            state.used_rule_prefilter = True
            root_cause, confidence, rec_action, summary = classification
        elif self.settings.use_bedrock:
            root_cause, confidence, rec_action, summary, in_tok, out_tok = self._classify_with_bedrock(
                event, state.findings
            )
            state.bedrock_input_tokens = in_tok
            state.bedrock_output_tokens = out_tok
        else:
            root_cause, confidence, rec_action, summary = self._local_agent_reasoning(event, state.findings)

        # Phase 3: Verify confidence & guardrails
        state.phase = "VERIFY"
        incident = IncidentRecord(
            message_id=msg.message_id,
            trace_id=event.trace_id,
            idempotency_key=event.idempotency_key,
            root_cause=root_cause,
            confidence=confidence,
            recommended_action=rec_action,
            summary=summary,
            agent_state=state,
        )

        # Phase 4: Act (bounded remediation vs human-in-the-loop gate)
        state.phase = "ACT"
        if confidence < self.settings.auto_approve_confidence or rec_action == RemediationType.ESCALATE_HUMAN:
            incident.status = IncidentStatus.AWAITING_APPROVAL
            incident.action_taken = RemediationType.NO_OP
            self.metrics.inc("incidents_awaiting_approval")
        else:
            self._execute_remediation(incident, state)

        elapsed_ms = round((time.perf_counter() - start) * 1000.0, 3)
        incident.triage_latency_ms = elapsed_ms
        incident.updated_at = utc_now_iso()

        self.metrics.observe_triage(
            latency_ms=elapsed_ms,
            used_rule_prefilter=state.used_rule_prefilter,
            input_tokens=state.bedrock_input_tokens,
            output_tokens=state.bedrock_output_tokens,
        )
        return incident

    def _call_tool(
        self, state: AgentStepState, step: int, tool_name: str, args: dict[str, Any]
    ) -> dict[str, Any]:
        fn = getattr(self.tools, tool_name)
        result = fn(**args)
        state.tool_calls.append(
            ToolCallRecord(
                step=step,
                tool_name=tool_name,
                arguments=args,
                result_summary=json.dumps(result)[:240],
            )
        )
        return result

    @staticmethod
    def _rule_prefilter(
        logs_res: dict[str, Any],
    ) -> tuple[RootCauseCategory, float, RemediationType, str] | None:
        """Deterministic pre-filter catching clear transient timeouts without LLM calls."""
        messages = " ".join(e.get("message", "") for e in logs_res.get("entries", []))
        if "TimeoutError" in messages or "timed out" in messages:
            return (
                RootCauseCategory.TRANSIENT_TIMEOUT,
                0.95,
                RemediationType.REPLAY_WITH_BACKOFF,
                "Rule pre-filter detected transient downstream TimeoutError; safe for exponential-backoff replay.",
            )
        if "DecodeError" in messages or "malformed JSON" in messages:
            return (
                RootCauseCategory.POISON_PILL,
                0.94,
                RemediationType.QUARANTINE_TO_S3,
                "Rule pre-filter detected unparseable poison-pill payload; quarantining to S3.",
            )
        return None

    def _local_agent_reasoning(
        self, event: CatalogEvent, findings: dict[str, Any]
    ) -> tuple[RootCauseCategory, float, RemediationType, str]:
        """Deterministic fallback reasoning engine when Bedrock is disabled."""
        messages = " ".join(e.get("message", "") for e in findings.get("logs", {}).get("entries", []))
        if "ValidationError" in messages or "missing required field" in messages:
            return (
                RootCauseCategory.SCHEMA_DRIFT,
                0.88,
                RemediationType.QUARANTINE_TO_S3,
                f"Schema validation failure on SKU {event.sku}; quarantining payload to S3 for schema review.",
            )
        if "ProvisionedThroughputExceededException" in messages or "hot partition" in messages:
            return (
                RootCauseCategory.HOT_PARTITION,
                0.85,
                RemediationType.TRIP_CIRCUIT_BREAKER,
                f"Hot-partition DynamoDB throttling detected on SKU {event.sku}; tripping circuit breaker and deferring.",
            )
        return (
            RootCauseCategory.UNKNOWN,
            0.55,
            RemediationType.ESCALATE_HUMAN,
            "Root cause ambiguous from available logs; escalating for human-in-the-loop review.",
        )

    def _classify_with_bedrock(
        self, event: CatalogEvent, findings: dict[str, Any]
    ) -> tuple[RootCauseCategory, float, RemediationType, str, int, int]:
        """Invoke Amazon Bedrock Converse API with multi-turn tool-use loop."""
        client = boto3.client("bedrock-runtime", region_name=self.settings.aws_region)
        messages: list[dict[str, Any]] = [
            {
                "role": "user",
                "content": [
                    {
                        "text": (
                            "You are AegisOps, an AWS SRE incident triage agent. "
                            "Use the provided tools if you need additional context, then classify the root cause "
                            "into one of: transient_timeout, schema_drift, hot_partition, poison_pill, unknown. "
                            "Recommend one action: replay_with_backoff, quarantine_to_s3, trip_circuit_breaker, escalate_human. "
                            "Return strict JSON with keys: root_cause, confidence (0-1), recommended_action, summary.\n"
                            f"Initial findings for trace_id={event.trace_id}: {json.dumps(findings)[:2500]}"
                        )
                    }
                ],
            }
        ]
        in_tok = 0
        out_tok = 0
        tool_config = {"tools": self.tools.bedrock_tool_specs()}

        for _ in range(4):
            resp = client.converse(
                modelId=self.settings.bedrock_model_id,
                messages=messages,
                toolConfig=tool_config,
                inferenceConfig={"maxTokens": 400, "temperature": 0.0},
            )
            usage = resp.get("usage", {})
            in_tok += int(usage.get("inputTokens", 0))
            out_tok += int(usage.get("outputTokens", 0))

            assistant_msg = resp["output"]["message"]
            messages.append(assistant_msg)

            if resp.get("stopReason") != "tool_use":
                text = next(
                    (b["text"] for b in assistant_msg.get("content", []) if "text" in b),
                    "",
                )
                try:
                    parsed = json.loads(text)
                    return (
                        RootCauseCategory(parsed["root_cause"]),
                        float(parsed["confidence"]),
                        RemediationType(parsed["recommended_action"]),
                        str(parsed["summary"]),
                        in_tok,
                        out_tok,
                    )
                except Exception:
                    break

            tool_results: list[dict[str, Any]] = []
            for block in assistant_msg.get("content", []):
                if "toolUse" in block:
                    tu = block["toolUse"]
                    fn = getattr(self.tools, tu["name"], None)
                    res = fn(**tu["input"]) if fn else {"error": "unknown_tool"}
                    tool_results.append(
                        {
                            "toolResult": {
                                "toolUseId": tu["toolUseId"],
                                "content": [{"json": res}],
                            }
                        }
                    )
            messages.append({"role": "user", "content": tool_results})

        rc, conf, act, summary = self._local_agent_reasoning(event, findings)
        return rc, conf, act, summary, in_tok, out_tok

    def _execute_remediation(self, incident: IncidentRecord, state: AgentStepState) -> None:
        if incident.recommended_action == RemediationType.REPLAY_WITH_BACKOFF:
            self._call_tool(
                state,
                4,
                "replay_dlq_message",
                {"message_id": incident.message_id, "backoff_seconds": 2},
            )
            incident.action_taken = RemediationType.REPLAY_WITH_BACKOFF
            incident.status = IncidentStatus.RESOLVED
            self.metrics.inc("remediations_replayed")
        elif incident.recommended_action == RemediationType.QUARANTINE_TO_S3:
            self._call_tool(
                state,
                4,
                "quarantine_malformed_payload",
                {"message_id": incident.message_id, "reason": incident.summary},
            )
            incident.action_taken = RemediationType.QUARANTINE_TO_S3
            incident.status = IncidentStatus.RESOLVED
            self.metrics.inc("remediations_quarantined")
        elif incident.recommended_action == RemediationType.TRIP_CIRCUIT_BREAKER:
            self._call_tool(state, 4, "trip_circuit_breaker", {"ttl_seconds": 30.0})
            incident.action_taken = RemediationType.TRIP_CIRCUIT_BREAKER
            incident.status = IncidentStatus.RESOLVED
            self.metrics.inc("remediations_circuit_tripped")
        else:
            incident.status = IncidentStatus.ESCALATED
            incident.action_taken = RemediationType.ESCALATE_HUMAN
            self.metrics.inc("incidents_escalated")
