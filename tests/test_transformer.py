"""Tests for the transformer module."""

import pytest
import pandas as pd

from framework.transformer import (
    compute_record_hashkey,
    add_framework_columns,
    csv_to_dataframe,
    dataframe_to_parquet_bytes,
    transform,
    cast_columns,
)


@pytest.fixture
def sample_csv():
    return b"customer_id,first_name,last_name,email\n1,Alice,Smith,alice@test.com\n2,Bob,Jones,bob@test.com\n"


@pytest.fixture
def sample_schema():
    return [
        {"name": "customer_id", "type": "int"},
        {"name": "first_name", "type": "string"},
        {"name": "last_name", "type": "string"},
        {"name": "email", "type": "string"},
    ]


class TestComputeRecordHashkey:
    def test_deterministic(self):
        row = pd.Series({"a": 1, "b": "hello"})
        hash1 = compute_record_hashkey(row)
        hash2 = compute_record_hashkey(row)
        assert hash1 == hash2

    def test_different_rows_different_hashes(self):
        row1 = pd.Series({"a": 1, "b": "hello"})
        row2 = pd.Series({"a": 2, "b": "world"})
        assert compute_record_hashkey(row1) != compute_record_hashkey(row2)

    def test_sha256_format(self):
        row = pd.Series({"a": 1})
        h = compute_record_hashkey(row)
        assert len(h) == 64  # SHA-256 hex digest length


class TestAddFrameworkColumns:
    def test_adds_columns(self):
        df = pd.DataFrame({"a": [1, 2], "b": ["x", "y"]})
        result = add_framework_columns(df)
        assert "record_hashkey" in result.columns
        assert "etl_timestamp" in result.columns
        assert len(result) == 2

    def test_does_not_modify_original(self):
        df = pd.DataFrame({"a": [1, 2]})
        original_cols = list(df.columns)
        add_framework_columns(df)
        assert list(df.columns) == original_cols


class TestCsvToDataframe:
    def test_basic_load(self, sample_csv):
        df = csv_to_dataframe(sample_csv)
        assert len(df) == 2
        assert list(df.columns) == ["customer_id", "first_name", "last_name", "email"]

    def test_with_schema(self, sample_csv, sample_schema):
        df = csv_to_dataframe(sample_csv, sample_schema)
        assert len(df) == 2


class TestTransform:
    def test_full_transform(self, sample_csv, sample_schema):
        df, parquet_bytes = transform(sample_csv, sample_schema)
        assert "record_hashkey" in df.columns
        assert "etl_timestamp" in df.columns
        assert len(df) == 2
        assert len(parquet_bytes) > 0

    def test_parquet_roundtrip(self, sample_csv):
        df, parquet_bytes = transform(sample_csv)
        import pyarrow.parquet as pq
        import io
        table = pq.read_table(io.BytesIO(parquet_bytes))
        assert table.num_rows == 2
        assert "record_hashkey" in table.column_names
