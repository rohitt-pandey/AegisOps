"""Configuration settings for AegisOps."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    """Runtime configuration loaded from environment variables."""

    backend: str = os.getenv("AEGISOPS_BACKEND", "memory")  # "memory" or "aws"
    aws_region: str = os.getenv("AWS_REGION", "us-east-1")
    aws_endpoint_url: str | None = os.getenv("AWS_ENDPOINT_URL") or None

    sqs_main_queue_name: str = os.getenv("SQS_MAIN_QUEUE_NAME", "aegisops-events")
    sqs_dlq_name: str = os.getenv("SQS_DLQ_NAME", "aegisops-events-dlq")
    dynamodb_table_name: str = os.getenv("DYNAMODB_TABLE_NAME", "aegisops-state")
    s3_bucket_name: str = os.getenv("S3_BUCKET_NAME", "aegisops-quarantine")
    cloudwatch_log_group: str = os.getenv("CLOUDWATCH_LOG_GROUP", "/aegisops/pipeline")

    bedrock_model_id: str = os.getenv(
        "BEDROCK_MODEL_ID", "anthropic.claude-3-haiku-20240307-v1:0"
    )
    use_bedrock: bool = os.getenv("AEGISOPS_USE_BEDROCK", "false").lower() == "true"

    max_receive_count: int = int(os.getenv("MAX_RECEIVE_COUNT", "3"))
    auto_approve_confidence: float = float(
        os.getenv("AUTO_APPROVE_CONFIDENCE", "0.80")
    )
    circuit_breaker_failure_threshold: int = int(
        os.getenv("CB_FAILURE_THRESHOLD", "3")
    )
    circuit_breaker_recovery_seconds: float = float(
        os.getenv("CB_RECOVERY_SECONDS", "30.0")
    )


def get_settings() -> Settings:
    """Return current settings from environment."""
    return Settings()
