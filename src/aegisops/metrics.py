"""Observability metrics for pipeline throughput, triage latency, and LLM cost."""

from __future__ import annotations

import math
import threading
from collections import Counter


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    idx = max(0, min(len(sorted_values) - 1, math.ceil((pct / 100.0) * len(sorted_values)) - 1))
    return round(sorted_values[idx], 3)


class MetricsRegistry:
    """Thread-safe metrics collector exposed via /metrics."""

    # Approximate Claude 3 Haiku on Bedrock pricing per 1K tokens
    INPUT_COST_PER_1K = 0.00025
    OUTPUT_COST_PER_1K = 0.00125

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: Counter[str] = Counter()
        self._triage_latencies_ms: list[float] = []
        self._input_tokens: int = 0
        self._output_tokens: int = 0

    def inc(self, name: str, value: int = 1) -> None:
        with self._lock:
            self._counters[name] += value

    def observe_triage(
        self,
        latency_ms: float,
        used_rule_prefilter: bool,
        input_tokens: int = 0,
        output_tokens: int = 0,
    ) -> None:
        with self._lock:
            self._triage_latencies_ms.append(latency_ms)
            self._counters["triage_total"] += 1
            if used_rule_prefilter:
                self._counters["triage_rule_prefilter_hits"] += 1
            else:
                self._counters["triage_llm_invocations"] += 1
            self._input_tokens += input_tokens
            self._output_tokens += output_tokens

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            sorted_lat = sorted(self._triage_latencies_ms)
            estimated_cost_usd = round(
                (self._input_tokens / 1000.0) * self.INPUT_COST_PER_1K
                + (self._output_tokens / 1000.0) * self.OUTPUT_COST_PER_1K,
                6,
            )
            return {
                "counters": dict(self._counters),
                "triage_latency_ms": {
                    "count": len(sorted_lat),
                    "p50": _percentile(sorted_lat, 50),
                    "p95": _percentile(sorted_lat, 95),
                    "p99": _percentile(sorted_lat, 99),
                },
                "bedrock_tokens": {
                    "input_tokens": self._input_tokens,
                    "output_tokens": self._output_tokens,
                    "estimated_cost_usd": estimated_cost_usd,
                },
            }
