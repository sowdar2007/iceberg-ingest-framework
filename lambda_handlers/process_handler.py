"""Processing Lambda handler.

Invoked by Step Functions to execute individual pipeline steps:
  - load_assurance: Validate the incoming file
  - transform: Convert CSV to Parquet with framework columns
  - iceberg_write: Write Parquet as Iceberg table to S3

Each step receives the full pipeline context and returns results
for the next step in the state machine.

Environment Variables:
    REGION: AWS region (default: ap-southeast-2).
    METADATA_TABLE: DynamoDB metadata table name.
"""

import json
import logging
import os
import tempfile

import boto3

from framework.config import load_pipeline_config_from_string, load_common_config
from framework.landing_zone import read_manifest, read_data_file, get_manifest_key
from framework.load_assurance import run_load_assurance, LoadAssuranceError
from framework.transformer import transform, csv_to_dataframe
from framework.iceberg_writer import write_to_iceberg
from framework.metadata_store import create_job_record, update_job_success, update_job_failure

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def _load_config_from_s3(config_bucket: str, config_key: str) -> str:
    """Download a config file from S3 and return its contents."""
    s3 = boto3.client("s3")
    response = s3.get_object(Bucket=config_bucket, Key=config_key)
    return response["Body"].read().decode("utf-8")


def handler(event, context):
    """Lambda handler dispatching to the appropriate pipeline step.

    The 'step' field in the event determines which operation to run.
    """
    step = event["step"]
    region = os.environ.get("REGION", "ap-southeast-2")

    logger.info("Processing step: %s", step)

    if step == "load_assurance":
        return _handle_load_assurance(event, region)
    elif step == "transform":
        return _handle_transform(event, region)
    elif step == "iceberg_write":
        return _handle_iceberg_write(event, region)
    else:
        raise ValueError(f"Unknown step: {step}")


def _handle_load_assurance(event: dict, region: str) -> dict:
    """Load assurance step: validate record count and checksum."""
    source_bucket = event["source_bucket"]
    data_key = event["data_key"]
    config_bucket = event["config_bucket"]
    pipeline_config_key = event["pipeline_config_key"]

    # Load pipeline config
    config_yaml = _load_config_from_s3(config_bucket, pipeline_config_key)
    pipeline_config = load_pipeline_config_from_string(config_yaml)
    pipe = pipeline_config["pipeline"]

    # Create job record
    job_id = create_job_record(
        pipeline_name=pipe["name"],
        source_file=f"s3://{source_bucket}/{data_key}",
        target_table=f"{pipe['target']['database']}.{pipe['target']['table']}",
        region=region,
    )

    # Read manifest and data
    manifest_key = get_manifest_key(data_key)
    manifest = read_manifest(source_bucket, manifest_key)
    csv_bytes = read_data_file(source_bucket, data_key)
    df = csv_to_dataframe(csv_bytes, pipe.get("schema"))

    try:
        la_result = run_load_assurance(df, manifest)
    except LoadAssuranceError as e:
        update_job_failure(job_id, str(e), region=region)
        raise

    logger.info("Load assurance passed for job %s", job_id)

    return {
        **event,
        "job_id": job_id,
        "load_assurance": la_result,
    }


def _handle_transform(event: dict, region: str) -> dict:
    """Transform step: CSV → Parquet with hashkey + etl_timestamp."""
    source_bucket = event["source_bucket"]
    data_key = event["data_key"]
    config_bucket = event["config_bucket"]
    pipeline_config_key = event["pipeline_config_key"]
    job_id = event["job_id"]

    config_yaml = _load_config_from_s3(config_bucket, pipeline_config_key)
    pipeline_config = load_pipeline_config_from_string(config_yaml)
    pipe = pipeline_config["pipeline"]

    csv_bytes = read_data_file(source_bucket, data_key)
    df, parquet_bytes = transform(csv_bytes, pipe.get("schema"))

    # Write parquet to a staging location in the config bucket
    staging_key = f"staging/{pipe['name']}/{data_key.split('/')[-1].replace('.csv', '.parquet')}"
    s3 = boto3.client("s3")
    s3.put_object(Bucket=config_bucket, Key=staging_key, Body=parquet_bytes)

    logger.info("Transform complete: %d records → %s", len(df), staging_key)

    return {
        **event,
        "staging_bucket": config_bucket,
        "staging_key": staging_key,
        "record_count": len(df),
    }


def _handle_iceberg_write(event: dict, region: str) -> dict:
    """Iceberg write step: write staged Parquet to Iceberg table."""
    staging_bucket = event["staging_bucket"]
    staging_key = event["staging_key"]
    config_bucket = event["config_bucket"]
    pipeline_config_key = event["pipeline_config_key"]
    job_id = event["job_id"]
    record_count = event["record_count"]
    la_result = event["load_assurance"]

    config_yaml = _load_config_from_s3(config_bucket, pipeline_config_key)
    pipeline_config = load_pipeline_config_from_string(config_yaml)
    pipe = pipeline_config["pipeline"]

    # Read staged parquet
    s3 = boto3.client("s3")
    response = s3.get_object(Bucket=staging_bucket, Key=staging_key)
    parquet_bytes = response["Body"].read()

    # Write to Iceberg
    iceberg_result = write_to_iceberg(
        parquet_bytes=parquet_bytes,
        database=pipe["target"]["database"],
        table_name=pipe["target"]["table"],
        s3_path=pipe["target"]["s3_path"],
        pipeline_schema=pipe["schema"],
        region=region,
    )

    # Clean up staging file
    s3.delete_object(Bucket=staging_bucket, Key=staging_key)

    logger.info("Iceberg write complete: %s", iceberg_result)

    return {
        **event,
        "iceberg_result": iceberg_result,
    }
