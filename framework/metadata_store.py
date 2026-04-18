from __future__ import annotations

"""Operational metadata store.

Uses DynamoDB to track job runs, status, failures, and data quality stats
for each pipeline execution. Provides auditability and operational visibility.
"""

import logging
import uuid
from datetime import datetime, timezone
from decimal import Decimal

import boto3

logger = logging.getLogger(__name__)

METADATA_TABLE_NAME = "iceberg_ingest_metadata"


def get_dynamodb_table(table_name: str = METADATA_TABLE_NAME, region: str = "ap-southeast-2"):
    dynamodb = boto3.resource("dynamodb", region_name=region)
    return dynamodb.Table(table_name)


def create_job_record(
    pipeline_name: str,
    source_file: str,
    target_table: str,
    table_name: str = METADATA_TABLE_NAME,
    region: str = "ap-southeast-2",
) -> str:
    """Create a new job metadata record with status RUNNING.

    Returns the generated job_id.
    """
    job_id = str(uuid.uuid4())
    table = get_dynamodb_table(table_name, region)

    item = {
        "job_id": job_id,
        "pipeline_name": pipeline_name,
        "source_file": source_file,
        "target_table": target_table,
        "status": "RUNNING",
        "start_time": datetime.now(timezone.utc).isoformat(),
        "end_time": None,
        "record_count": None,
        "checksum_result": None,
        "load_assurance_details": None,
        "error_message": None,
    }

    table.put_item(Item=item)
    logger.info("Created job record %s for pipeline %s", job_id, pipeline_name)
    return job_id


def update_job_success(
    job_id: str,
    record_count: int,
    load_assurance_details: dict,
    table_name: str = METADATA_TABLE_NAME,
    region: str = "ap-southeast-2",
) -> None:
    """Mark a job as successful with data quality stats."""
    table = get_dynamodb_table(table_name, region)

    # Convert floats to Decimal for DynamoDB
    sanitized = _sanitize_for_dynamodb(load_assurance_details)

    table.update_item(
        Key={"job_id": job_id},
        UpdateExpression=(
            "SET #status = :status, end_time = :end_time, "
            "record_count = :count, load_assurance_details = :la_details, "
            "checksum_result = :checksum"
        ),
        ExpressionAttributeNames={"#status": "status"},
        ExpressionAttributeValues={
            ":status": "SUCCESS",
            ":end_time": datetime.now(timezone.utc).isoformat(),
            ":count": record_count,
            ":la_details": sanitized,
            ":checksum": "PASS",
        },
    )
    logger.info("Job %s marked as SUCCESS (%d records)", job_id, record_count)


def update_job_failure(
    job_id: str,
    error_message: str,
    load_assurance_details: dict | None = None,
    table_name: str = METADATA_TABLE_NAME,
    region: str = "ap-southeast-2",
) -> None:
    """Mark a job as failed with error details."""
    table = get_dynamodb_table(table_name, region)

    sanitized = _sanitize_for_dynamodb(load_assurance_details) if load_assurance_details else None

    table.update_item(
        Key={"job_id": job_id},
        UpdateExpression=(
            "SET #status = :status, end_time = :end_time, "
            "error_message = :error, load_assurance_details = :la_details, "
            "checksum_result = :checksum"
        ),
        ExpressionAttributeNames={"#status": "status"},
        ExpressionAttributeValues={
            ":status": "FAILED",
            ":end_time": datetime.now(timezone.utc).isoformat(),
            ":error": error_message[:1000],  # Truncate long errors
            ":la_details": sanitized,
            ":checksum": "FAIL",
        },
    )
    logger.info("Job %s marked as FAILED: %s", job_id, error_message[:200])


def get_job_record(
    job_id: str,
    table_name: str = METADATA_TABLE_NAME,
    region: str = "ap-southeast-2",
) -> dict | None:
    """Retrieve a job metadata record by job_id."""
    table = get_dynamodb_table(table_name, region)
    response = table.get_item(Key={"job_id": job_id})
    return response.get("Item")


def get_latest_job_for_pipeline(
    pipeline_name: str,
    table_name: str = METADATA_TABLE_NAME,
    region: str = "ap-southeast-2",
) -> dict | None:
    """Get the most recent job record for a pipeline (by start_time)."""
    table = get_dynamodb_table(table_name, region)

    response = table.scan(
        FilterExpression=boto3.dynamodb.conditions.Attr("pipeline_name").eq(pipeline_name),
    )

    items = response.get("Items", [])
    if not items:
        return None

    return sorted(items, key=lambda x: x.get("start_time", ""), reverse=True)[0]


def _sanitize_for_dynamodb(obj):
    """Convert floats to Decimal for DynamoDB compatibility."""
    if isinstance(obj, dict):
        return {k: _sanitize_for_dynamodb(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [_sanitize_for_dynamodb(v) for v in obj]
    elif isinstance(obj, float):
        return Decimal(str(obj))
    return obj
