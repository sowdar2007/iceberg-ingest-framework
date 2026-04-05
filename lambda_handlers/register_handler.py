"""Registration Lambda handler.

Final step in the Step Functions pipeline. Handles:
  1. Verifying table registration in Glue Catalog
  2. Granting Lake Formation permissions to SnowflakeIcebergRole
  3. Updating the operational metadata store with success status

Environment Variables:
    REGION: AWS region (default: ap-southeast-2).
    CATALOG_ID: AWS Glue Catalog ID (default: 335973529503).
    SNOWFLAKE_ROLE_ARN: IAM role ARN for Snowflake access.
"""

import json
import logging
import os

import boto3

from framework.config import load_pipeline_config_from_string
from framework.catalog_registrar import table_exists, ensure_database_exists
from framework.permissions import grant_table_permissions
from framework.metadata_store import update_job_success, update_job_failure

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def _load_config_from_s3(config_bucket: str, config_key: str) -> str:
    s3 = boto3.client("s3")
    response = s3.get_object(Bucket=config_bucket, Key=config_key)
    return response["Body"].read().decode("utf-8")


def handler(event, context):
    """Lambda handler for registration and permissions step."""
    region = os.environ.get("REGION", "ap-southeast-2")
    catalog_id = os.environ.get("CATALOG_ID", "335973529503")
    snowflake_role_arn = os.environ.get(
        "SNOWFLAKE_ROLE_ARN",
        "arn:aws:iam::335973529503:role/SnowflakeIcebergRole",
    )

    config_bucket = event["config_bucket"]
    pipeline_config_key = event["pipeline_config_key"]
    job_id = event["job_id"]
    record_count = event["record_count"]
    la_result = event["load_assurance"]

    config_yaml = _load_config_from_s3(config_bucket, pipeline_config_key)
    pipeline_config = load_pipeline_config_from_string(config_yaml)
    pipe = pipeline_config["pipeline"]
    target = pipe["target"]

    try:
        # Ensure Glue database exists
        ensure_database_exists(target["database"], region)

        # Verify table was created by Iceberg writer
        if not table_exists(target["database"], target["table"], region):
            raise RuntimeError(
                f"Table {target['database']}.{target['table']} not found in Glue catalog "
                "after Iceberg write step"
            )

        logger.info("Table %s.%s verified in Glue catalog", target["database"], target["table"])

        # Grant Lake Formation permissions
        perms = pipe.get("permissions", {})
        role_arn = perms.get("iam_role_arn", snowflake_role_arn)
        grants = perms.get("grants", ["SELECT", "DESCRIBE"])

        grant_table_permissions(
            database=target["database"],
            table_name=target["table"],
            iam_role_arn=role_arn,
            grants=grants,
            catalog_id=catalog_id,
            region=region,
        )

        # Update metadata — success
        update_job_success(
            job_id=job_id,
            record_count=record_count,
            load_assurance_details=la_result,
            region=region,
        )

        logger.info("Pipeline %s completed successfully (job: %s)", pipe["name"], job_id)

        return {
            "statusCode": 200,
            "body": json.dumps({
                "job_id": job_id,
                "status": "SUCCESS",
                "table": f"{target['database']}.{target['table']}",
                "record_count": record_count,
            }),
        }

    except Exception as e:
        update_job_failure(job_id, str(e), la_result, region=region)
        logger.error("Registration step failed for job %s: %s", job_id, e)
        raise
