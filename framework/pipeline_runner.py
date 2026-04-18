from __future__ import annotations

"""Pipeline runner — orchestrator.

Ties together all framework components to execute a complete pipeline:
  1. Read manifest + data from landing zone
  2. Run load assurance checks
  3. Transform CSV → Parquet (with hashkey + etl_timestamp)
  4. Write to Iceberg table in S3
  5. Grant Lake Formation permissions
  6. Update operational metadata store
"""

import logging

from framework.config import load_pipeline_config, merge_configs, load_common_config
from framework.landing_zone import read_manifest, read_data_file, get_manifest_key
from framework.load_assurance import run_load_assurance, LoadAssuranceError
from framework.transformer import transform, csv_to_dataframe
from framework.iceberg_writer import write_to_iceberg
from framework.permissions import grant_pipeline_permissions
from framework.metadata_store import create_job_record, update_job_success, update_job_failure

logger = logging.getLogger(__name__)


def run_load_assurance_step(
    bucket: str,
    data_key: str,
    pipeline_config: dict,
    job_id: str,
    region: str = "ap-southeast-2",
) -> dict:
    """Step 1: Load assurance — validate the incoming file.

    Returns the load assurance result dict.
    Raises LoadAssuranceError on failure.
    """
    pipe = pipeline_config["pipeline"]
    schema = pipe.get("schema")

    manifest_key = get_manifest_key(data_key)
    logger.info("Reading manifest: s3://%s/%s", bucket, manifest_key)
    manifest = read_manifest(bucket, manifest_key)

    logger.info("Reading data file: s3://%s/%s", bucket, data_key)
    csv_bytes = read_data_file(bucket, data_key)
    df = csv_to_dataframe(csv_bytes, schema)

    try:
        la_result = run_load_assurance(df, manifest)
    except LoadAssuranceError as e:
        update_job_failure(job_id, str(e))
        raise

    return {
        "load_assurance": la_result,
        "csv_bytes": csv_bytes,
        "manifest": manifest,
    }


def run_transform_step(
    csv_bytes: bytes,
    pipeline_config: dict,
) -> dict:
    """Step 2: Transform CSV → Parquet with framework columns.

    Returns dict with enriched_df and parquet_bytes.
    """
    pipe = pipeline_config["pipeline"]
    schema = pipe.get("schema")

    df, parquet_bytes = transform(csv_bytes, schema)

    return {
        "dataframe": df,
        "parquet_bytes": parquet_bytes,
        "record_count": len(df),
    }


def run_iceberg_write_step(
    parquet_bytes: bytes,
    pipeline_config: dict,
    region: str = "ap-southeast-2",
) -> dict:
    """Step 3: Write Parquet to Iceberg table in S3."""
    pipe = pipeline_config["pipeline"]
    target = pipe["target"]

    result = write_to_iceberg(
        parquet_bytes=parquet_bytes,
        database=target["database"],
        table_name=target["table"],
        s3_path=target["s3_path"],
        pipeline_schema=pipe["schema"],
        region=region,
    )
    return result


def run_register_permissions_step(
    pipeline_config: dict,
    region: str = "ap-southeast-2",
) -> None:
    """Step 4: Grant Lake Formation permissions."""
    grant_pipeline_permissions(pipeline_config, region)


def run_pipeline(
    bucket: str,
    data_key: str,
    pipeline_config_path: str,
    common_config_path: str | None = None,
    region: str = "ap-southeast-2",
) -> dict:
    """Execute the full pipeline end-to-end.

    This is the main entry point used by Lambda handlers.

    Args:
        bucket: S3 bucket where the data file landed.
        data_key: S3 key of the data file.
        pipeline_config_path: Local path to the pipeline YAML.
        common_config_path: Optional path to shared config YAML.
        region: AWS region.

    Returns:
        dict with job_id, status, and metadata.
    """
    # Load config
    pipeline_config = load_pipeline_config(pipeline_config_path)
    if common_config_path:
        common = load_common_config(common_config_path)
        pipeline_config = merge_configs(common, pipeline_config)

    pipe = pipeline_config["pipeline"]
    target = pipe["target"]

    # Create job record
    job_id = create_job_record(
        pipeline_name=pipe["name"],
        source_file=f"s3://{bucket}/{data_key}",
        target_table=f"{target['database']}.{target['table']}",
        region=region,
    )

    try:
        # Step 1: Load assurance
        logger.info("[%s] Step 1: Load assurance", job_id)
        la_result = run_load_assurance_step(bucket, data_key, pipeline_config, job_id, region)

        # Step 2: Transform
        logger.info("[%s] Step 2: Transform", job_id)
        transform_result = run_transform_step(la_result["csv_bytes"], pipeline_config)

        # Step 3: Iceberg write
        logger.info("[%s] Step 3: Iceberg write", job_id)
        iceberg_result = run_iceberg_write_step(
            transform_result["parquet_bytes"], pipeline_config, region
        )

        # Step 4: Register & permissions
        logger.info("[%s] Step 4: Register & permissions", job_id)
        run_register_permissions_step(pipeline_config, region)

        # Update metadata — success
        update_job_success(
            job_id=job_id,
            record_count=transform_result["record_count"],
            load_assurance_details=la_result["load_assurance"],
            region=region,
        )

        logger.info("[%s] Pipeline completed successfully", job_id)
        return {
            "job_id": job_id,
            "status": "SUCCESS",
            "record_count": transform_result["record_count"],
            "iceberg": iceberg_result,
        }

    except LoadAssuranceError:
        # Already marked as failed in run_load_assurance_step
        raise
    except Exception as e:
        update_job_failure(job_id, str(e), region=region)
        logger.error("[%s] Pipeline failed: %s", job_id, e)
        raise
