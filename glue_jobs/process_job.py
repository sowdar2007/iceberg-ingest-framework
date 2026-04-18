"""Glue Python Shell job for Iceberg Ingest processing.

Replaces the ProcessFunction Lambda. Runs all three processing steps
in a single job invocation:
  1. Load assurance — validate record count and checksum against manifest
  2. Transform — CSV to Parquet with hashkey + etl_timestamp
  3. Iceberg write — write Parquet to Iceberg table via Glue catalog

Invoked by Step Functions via Glue:StartJobRun.

Job Parameters (passed via Step Functions --arguments):
    --source_bucket: S3 landing zone bucket
    --data_key: S3 key of the CSV data file
    --config_bucket: S3 bucket containing pipeline YAML configs
    --pipeline_config_key: S3 key of the pipeline config YAML
    --region: AWS region
    --metadata_table: DynamoDB metadata table name
"""

import json
import logging
import sys

import boto3

# Glue provides awsglue in the Python Shell environment
from awsglue.utils import getResolvedOptions

# Framework modules — uploaded as extra-py-files or bundled in S3
from framework.config import load_pipeline_config_from_string
from framework.landing_zone import read_manifest, read_data_file, get_manifest_key
from framework.load_assurance import run_load_assurance, LoadAssuranceError
from framework.transformer import transform, csv_to_dataframe
from framework.iceberg_writer import write_to_iceberg
from framework.metadata_store import create_job_record, update_job_success, update_job_failure

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def load_config_from_s3(config_bucket: str, config_key: str) -> str:
    """Download a config file from S3 and return its contents."""
    s3 = boto3.client("s3")
    response = s3.get_object(Bucket=config_bucket, Key=config_key)
    return response["Body"].read().decode("utf-8")


def main():
    args = getResolvedOptions(sys.argv, [
        "source_bucket",
        "data_key",
        "config_bucket",
        "pipeline_config_key",
        "region",
        "metadata_table",
    ])

    source_bucket = args["source_bucket"]
    data_key = args["data_key"]
    config_bucket = args["config_bucket"]
    pipeline_config_key = args["pipeline_config_key"]
    region = args["region"]
    metadata_table = args["metadata_table"]

    # ── Load pipeline config ─────────────────────────────────────
    config_yaml = load_config_from_s3(config_bucket, pipeline_config_key)
    pipeline_config = load_pipeline_config_from_string(config_yaml)
    pipe = pipeline_config["pipeline"]

    logger.info("Processing pipeline: %s (table: %s)", pipe["name"], pipe["target"]["table"])

    # ── Create job record ────────────────────────────────────────
    job_id = create_job_record(
        pipeline_name=pipe["name"],
        source_file=f"s3://{source_bucket}/{data_key}",
        target_table=f"{pipe['target']['database']}.{pipe['target']['table']}",
        table_name=metadata_table,
        region=region,
    )
    logger.info("Job ID: %s", job_id)

    try:
        # ── Step 1: Load Assurance ───────────────────────────────
        manifest_key = get_manifest_key(data_key)
        manifest = read_manifest(source_bucket, manifest_key)
        csv_bytes = read_data_file(source_bucket, data_key)
        df = csv_to_dataframe(csv_bytes, pipe.get("schema"))

        la_result = run_load_assurance(df, manifest)
        logger.info("Load assurance PASSED for job %s", job_id)

        # ── Step 2: Transform ────────────────────────────────────
        df_transformed, parquet_bytes = transform(csv_bytes, pipe.get("schema"))
        record_count = len(df_transformed)
        logger.info("Transform complete: %d records", record_count)

        # ── Step 3: Iceberg Write ────────────────────────────────
        iceberg_result = write_to_iceberg(
            parquet_bytes=parquet_bytes,
            database=pipe["target"]["database"],
            table_name=pipe["target"]["table"],
            s3_path=pipe["target"]["s3_path"],
            pipeline_schema=pipe["schema"],
            region=region,
        )
        logger.info("Iceberg write complete: %s", iceberg_result)

        # ── Update metadata: SUCCESS ─────────────────────────────
        update_job_success(
            job_id=job_id,
            record_count=record_count,
            load_assurance_details=la_result,
            table_name=metadata_table,
            region=region,
        )

        # Write output for Step Functions to read
        output = {
            "job_id": job_id,
            "status": "SUCCESS",
            "record_count": record_count,
            "load_assurance": la_result,
            "iceberg_result": iceberg_result,
        }
        # Glue Python Shell captures print output; Step Functions reads it
        print(json.dumps(output))

    except LoadAssuranceError as e:
        logger.error("Load assurance FAILED: %s", e)
        update_job_failure(job_id, str(e), table_name=metadata_table, region=region)
        raise

    except Exception as e:
        logger.error("Pipeline FAILED: %s", e, exc_info=True)
        update_job_failure(job_id, str(e), table_name=metadata_table, region=region)
        raise


if __name__ == "__main__":
    main()
