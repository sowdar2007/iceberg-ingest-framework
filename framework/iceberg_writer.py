"""Iceberg table writer.

Writes Parquet data to S3 in Apache Iceberg format using PyIceberg
with the Glue catalog backend.
"""

import logging
from datetime import datetime, timezone

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
    TimestamptzType,
)

logger = logging.getLogger(__name__)

# Map pipeline YAML types to PyIceberg types
ICEBERG_TYPE_MAP = {
    "int": IntegerType(),
    "integer": IntegerType(),
    "long": LongType(),
    "string": StringType(),
    "date": DateType(),
    "timestamp": TimestamptzType(),
    "float": FloatType(),
    "double": DoubleType(),
    "boolean": BooleanType(),
}


def _parse_decimal_type(type_str: str) -> DecimalType:
    """Parse 'decimal(p, s)' string into DecimalType."""
    inner = type_str.replace("decimal", "").strip("() ")
    parts = inner.split(",")
    precision = int(parts[0].strip())
    scale = int(parts[1].strip()) if len(parts) > 1 else 0
    return DecimalType(precision=precision, scale=scale)


def build_iceberg_schema(pipeline_schema: list[dict]) -> Schema:
    """Build a PyIceberg Schema from the pipeline YAML schema definition.

    Automatically appends record_hashkey (string) and etl_timestamp (timestamptz).
    """
    fields = []
    field_id = 1

    for col in pipeline_schema:
        col_type = col["type"].lower()
        if col_type.startswith("decimal"):
            iceberg_type = _parse_decimal_type(col_type)
        elif col_type in ICEBERG_TYPE_MAP:
            iceberg_type = ICEBERG_TYPE_MAP[col_type]
        else:
            iceberg_type = StringType()

        fields.append(NestedField(field_id=field_id, name=col["name"], type=iceberg_type, required=False))
        field_id += 1

    # Framework columns
    fields.append(NestedField(field_id=field_id, name="record_hashkey", type=StringType(), required=False))
    field_id += 1
    fields.append(NestedField(field_id=field_id, name="etl_timestamp", type=TimestamptzType(), required=False))

    return Schema(*fields)


def get_glue_catalog(catalog_name: str = "glue", region: str = "ap-southeast-2") -> object:
    """Load the Glue-backed Iceberg catalog."""
    return load_catalog(
        catalog_name,
        **{
            "type": "glue",
            "s3.region": region,
            "glue.region": region,
        },
    )


def write_to_iceberg(
    parquet_bytes: bytes,
    database: str,
    table_name: str,
    s3_path: str,
    pipeline_schema: list[dict],
    region: str = "ap-southeast-2",
    catalog_name: str = "glue",
) -> dict:
    """Write Parquet data to an Iceberg table in S3 via Glue catalog.

    Creates the table if it doesn't exist, then appends data.

    Returns metadata dict with record count and table location.
    """
    import io
    catalog = get_glue_catalog(catalog_name, region)
    iceberg_schema = build_iceberg_schema(pipeline_schema)
    table_identifier = f"{database}.{table_name}"

    # Read parquet into Arrow table
    arrow_table = pq.read_table(io.BytesIO(parquet_bytes))

    try:
        table = catalog.load_table(table_identifier)
        logger.info("Loaded existing Iceberg table: %s", table_identifier)
    except Exception:
        logger.info("Creating new Iceberg table: %s at %s", table_identifier, s3_path)
        table = catalog.create_table(
            identifier=table_identifier,
            schema=iceberg_schema,
            location=s3_path,
        )

    # Overwrite for idempotency
    table.overwrite(arrow_table)
    logger.info("Wrote %d records to Iceberg table %s", len(arrow_table), table_identifier)

    return {
        "table": table_identifier,
        "location": s3_path,
        "records_written": len(arrow_table),
    }
