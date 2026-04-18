"""S3 Event Trigger Lambda.

Triggered by S3 event notifications when a new data file lands in
the landing zone. Starts a Step Functions execution for the pipeline.

Environment Variables:
    STATE_MACHINE_ARN: ARN of the Step Functions state machine.
    PIPELINE_CONFIG_BUCKET: S3 bucket containing pipeline YAML configs.
    REGION: AWS region (default: ap-southeast-2).
"""

import json
import logging
import os

import boto3

from framework.landing_zone import parse_s3_event

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def handler(event, context):
    """Lambda handler for S3 event trigger.

    Parses the S3 event, resolves the pipeline config, and starts
    a Step Functions execution.
    """
    state_machine_arn = os.environ["STATE_MACHINE_ARN"]
    config_bucket = os.environ["PIPELINE_CONFIG_BUCKET"]
    metadata_table = os.environ.get("METADATA_TABLE", "iceberg_ingest_metadata_dev")
    region = os.environ.get("REGION", "ap-southeast-2")

    # Parse S3 event
    file_info = parse_s3_event(event)

    if not file_info["is_data_file"]:
        logger.info("Ignoring non-data file: %s", file_info["key"])
        return {"statusCode": 200, "body": "Skipped non-data file"}

    logger.info(
        "New data file detected: s3://%s/%s (table: %s, source: %s)",
        file_info["bucket"],
        file_info["key"],
        file_info["table_name"],
        file_info["source_system"],
    )

    # Build Step Functions input
    sf_input = {
        "source_bucket": file_info["bucket"],
        "data_key": file_info["key"],
        "table_name": file_info["table_name"],
        "source_system": file_info["source_system"],
        "config_bucket": config_bucket,
        "pipeline_config_key": f"pipelines/{file_info['table_name']}/pipeline.yaml",
        "common_config_key": "shared/common_config.yaml",
        "region": region,
        "metadata_table": metadata_table,
    }

    # Include timestamp to allow re-processing same file
    import time
    timestamp = int(time.time())
    execution_name = (
        f"{file_info['table_name']}-{file_info['filename']}-{timestamp}"
        .replace(".", "-")
        .replace("/", "-")
        .replace(" ", "-")[:80]
    )

    sfn = boto3.client("stepfunctions", region_name=region)
    response = sfn.start_execution(
        stateMachineArn=state_machine_arn,
        name=execution_name,
        input=json.dumps(sf_input),
    )

    logger.info("Started Step Functions execution: %s", response["executionArn"])

    return {
        "statusCode": 200,
        "body": json.dumps({
            "executionArn": response["executionArn"],
            "table_name": file_info["table_name"],
            "source_file": file_info["key"],
        }),
    }
