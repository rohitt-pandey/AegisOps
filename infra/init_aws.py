"""Provision SQS (main + DLQ redrive), DynamoDB, S3, and CloudWatch Logs in AWS or LocalStack."""

from __future__ import annotations

import json
import os

import boto3


def provision() -> None:
    region = os.getenv("AWS_REGION", "us-east-1")
    endpoint = os.getenv("AWS_ENDPOINT_URL") or None
    kwargs = {"region_name": region}
    if endpoint:
        kwargs["endpoint_url"] = endpoint

    sqs = boto3.client("sqs", **kwargs)
    ddb = boto3.client("dynamodb", **kwargs)
    s3 = boto3.client("s3", **kwargs)
    logs = boto3.client("logs", **kwargs)

    dlq_name = os.getenv("SQS_DLQ_NAME", "aegisops-events-dlq")
    main_name = os.getenv("SQS_MAIN_QUEUE_NAME", "aegisops-events")
    table_name = os.getenv("DYNAMODB_TABLE_NAME", "aegisops-state")
    bucket_name = os.getenv("S3_BUCKET_NAME", "aegisops-quarantine")
    log_group = os.getenv("CLOUDWATCH_LOG_GROUP", "/aegisops/pipeline")

    dlq_url = sqs.create_queue(QueueName=dlq_name)["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    redrive_policy = json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "3"})
    sqs.create_queue(QueueName=main_name, Attributes={"RedrivePolicy": redrive_policy})

    existing_tables = ddb.list_tables()["TableNames"]
    if table_name not in existing_tables:
        ddb.create_table(
            TableName=table_name,
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )

    existing_buckets = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if bucket_name not in existing_buckets:
        s3.create_bucket(Bucket=bucket_name)

    try:
        logs.create_log_group(logGroupName=log_group)
    except logs.exceptions.ResourceAlreadyExistsException:
        pass

    print(f"Provisioned AWS resources at endpoint={endpoint or 'aws-prod'} in {region}")


if __name__ == "__main__":
    provision()
