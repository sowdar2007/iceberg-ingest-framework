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
    fields.append(NestedField(field_id=field_id, name="etl_timestamp", type=TimestampType(), required=False))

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


# Mapping from pyiceberg types to pyarrow types
_ICEBERG_TO_ARROW = {
    "BooleanType": pa.bool_(),
    "IntegerType": pa.int32(),
    "LongType": pa.int64(),
    "FloatType": pa.float32(),
    "DoubleType": pa.float64(),
    "StringType": pa.string(),
    "DateType": pa.date32(),
    "TimestampType": pa.timestamp("us"),
    "TimestamptzType": pa.timestamp("us", tz="UTC"),
}


def _iceberg_type_to_arrow(iceberg_type) -> pa.DataType:
    """Convert a pyiceberg type to a pyarrow type."""
    type_name = type(iceberg_type).__name__
    if type_name == "DecimalType":
        return pa.decimal128(iceberg_type.precision, iceberg_type.scale)
    if type_name in _ICEBERG_TO_ARROW:
        return _ICEBERG_TO_ARROW[type_name]
    return pa.string()


def _cast_arrow_to_iceberg_schema(arrow_table: pa.Table, iceberg_schema: Schema) -> pa.Table:
    """Cast an Arrow table's columns to match the Iceberg schema types."""
    target_fields = {field.name: field for field in iceberg_schema.fields}
    new_columns = []
    new_fields = []
    for col_name in arrow_table.column_names:
        col = arrow_table.column(col_name)
        if col_name in target_fields:
            target_type = _iceberg_type_to_arrow(target_fields[col_name].field_type)
            if col.type != target_type:
                col = col.cast(target_type)
            new_fields.append(pa.field(col_name, target_type))
        else:
            new_fields.append(pa.field(col_name, col.type))
        new_columns.append(col)
    return pa.table(dict(zip(arrow_table.column_names, new_columns)), schema=pa.schema(new_fields))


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

    # Cast arrow table to match the Iceberg schema types
    arrow_table = _cast_arrow_to_iceberg_schema(arrow_table, iceberg_schema)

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
