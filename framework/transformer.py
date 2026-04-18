from __future__ import annotations

"""Data transformer.

Converts CSV data to Parquet format with two additional columns:
  - record_hashkey: SHA-256 hash of all field values concatenated
  - etl_timestamp: Timestamp of when the ETL process ran
"""

import hashlib
import io
import logging
from datetime import datetime, timezone

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

# Mapping from YAML schema types to pandas/pyarrow types
TYPE_MAP = {
    "int": "int64",
    "integer": "int64",
    "string": "str",
    "date": "str",  # parsed later
    "decimal": "float64",
    "timestamp": "str",  # parsed later
    "float": "float64",
    "double": "float64",
    "boolean": "bool",
}


def compute_record_hashkey(row: pd.Series) -> str:
    """Compute SHA-256 hash of all field values in a row."""
    concatenated = "|".join(str(v) for v in row.values)
    return hashlib.sha256(concatenated.encode("utf-8")).hexdigest()


def add_framework_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Add record_hashkey and etl_timestamp columns to the DataFrame."""
    etl_ts = datetime.now(timezone.utc).replace(tzinfo=None)

    df = df.copy()
    df["record_hashkey"] = df.apply(compute_record_hashkey, axis=1)
    df["etl_timestamp"] = etl_ts

    logger.info("Added record_hashkey and etl_timestamp columns (%s)", etl_ts.isoformat())
    return df


def cast_columns(df: pd.DataFrame, schema: list[dict]) -> pd.DataFrame:
    """Cast DataFrame columns to types defined in the pipeline schema."""
    df = df.copy()
    for col_def in schema:
        col_name = col_def["name"]
        col_type = col_def["type"].lower()

        if col_name not in df.columns:
            continue

        if col_type == "date":
            df[col_name] = pd.to_datetime(df[col_name]).dt.date
        elif col_type == "timestamp":
            df[col_name] = pd.to_datetime(df[col_name])
        elif col_type.startswith("decimal"):
            df[col_name] = pd.to_numeric(df[col_name], errors="coerce")
        elif col_type in TYPE_MAP:
            pandas_type = TYPE_MAP[col_type]
            if pandas_type == "str":
                df[col_name] = df[col_name].astype(str)
            elif pandas_type == "int64":
                df[col_name] = pd.to_numeric(df[col_name], errors="coerce").astype("Int64")
            else:
                df[col_name] = df[col_name].astype(pandas_type)
    return df


def csv_to_dataframe(csv_bytes: bytes, schema: list[dict] | None = None) -> pd.DataFrame:
    """Read CSV bytes into a pandas DataFrame, optionally applying schema types."""
    df = pd.read_csv(io.BytesIO(csv_bytes))
    if schema:
        df = cast_columns(df, schema)
    return df


def dataframe_to_parquet_bytes(df: pd.DataFrame) -> bytes:
    """Convert a DataFrame to Parquet format and return as bytes."""
    table = pa.Table.from_pandas(df)
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


def transform(csv_bytes: bytes, schema: list[dict] | None = None) -> tuple[pd.DataFrame, bytes]:
    """Full transform pipeline: CSV → DataFrame → add columns → Parquet bytes.

    Returns (enriched_dataframe, parquet_bytes).
    """
    df = csv_to_dataframe(csv_bytes, schema)
    df = add_framework_columns(df)
    parquet_bytes = dataframe_to_parquet_bytes(df)
    logger.info("Transformed %d rows to Parquet (%d bytes)", len(df), len(parquet_bytes))
    return df, parquet_bytes
