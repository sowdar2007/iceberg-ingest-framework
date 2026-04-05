"""Landing zone utilities.

Manages S3 landing zone paths and file discovery. Landing zone convention:
  s3://iceberg-ingest-landing-{source_system_code}/{table_name}/data/{file}.csv
  s3://iceberg-ingest-landing-{source_system_code}/{table_name}/manifest/{file}.manifest.json
"""

import json
import logging

import boto3

logger = logging.getLogger(__name__)

LANDING_BUCKET_PREFIX = "iceberg-ingest-landing"


def get_landing_bucket_name(source_system_code: str) -> str:
    """Return the landing zone bucket name for a source system."""
    return f"{LANDING_BUCKET_PREFIX}-{source_system_code.lower()}"


def parse_s3_event(event: dict) -> dict:
    """Parse an S3 event notification and extract file metadata.

    Returns dict with: bucket, key, source_system, table_name, filename, is_data_file
    """
    record = event["Records"][0]
    bucket = record["s3"]["bucket"]["name"]
    key = record["s3"]["object"]["key"]

    parts = key.split("/")
    # Expected: {table_name}/data/{filename}.csv
    table_name = parts[0] if len(parts) >= 3 else None
    is_data_file = len(parts) >= 3 and parts[1] == "data"
    filename = parts[-1]

    # Extract source system from bucket name
    source_system = bucket.replace(f"{LANDING_BUCKET_PREFIX}-", "")

    return {
        "bucket": bucket,
        "key": key,
        "source_system": source_system,
        "table_name": table_name,
        "filename": filename,
        "is_data_file": is_data_file,
    }


def get_manifest_key(data_key: str) -> str:
    """Derive the manifest file key from a data file key.

    data key:     {table}/data/file.csv
    manifest key: {table}/manifest/file.manifest.json
    """
    parts = data_key.split("/")
    data_filename = parts[-1]
    base_name = data_filename.rsplit(".", 1)[0]
    manifest_filename = f"{base_name}.manifest.json"
    parts[-2] = "manifest"
    parts[-1] = manifest_filename
    return "/".join(parts)


def read_manifest(bucket: str, manifest_key: str) -> dict:
    """Read and parse a manifest JSON file from S3."""
    s3 = boto3.client("s3")
    response = s3.get_object(Bucket=bucket, Key=manifest_key)
    content = response["Body"].read().decode("utf-8")
    manifest = json.loads(content)
    logger.info("Loaded manifest from s3://%s/%s: %s", bucket, manifest_key, manifest)
    return manifest


def read_data_file(bucket: str, key: str) -> bytes:
    """Read a data file from S3 and return raw bytes."""
    s3 = boto3.client("s3")
    response = s3.get_object(Bucket=bucket, Key=key)
    return response["Body"].read()
