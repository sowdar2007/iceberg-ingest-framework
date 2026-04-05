"""Tests for the load assurance module."""

import pytest
import pandas as pd

from framework.load_assurance import (
    validate_record_count,
    validate_checksum,
    run_load_assurance,
    LoadAssuranceError,
)


@pytest.fixture
def sample_df():
    return pd.DataFrame({
        "customer_id": [1, 2, 3, 4, 5],
        "first_name": ["Alice", "Bob", "Carol", "Dave", "Eve"],
        "amount": [100.50, 200.25, 300.75, 400.00, 500.50],
    })


class TestValidateRecordCount:
    def test_matching_count(self, sample_df):
        assert validate_record_count(sample_df, 5) is True

    def test_mismatched_count(self, sample_df):
        assert validate_record_count(sample_df, 10) is False

    def test_zero_count_empty_df(self):
        df = pd.DataFrame({"a": []})
        assert validate_record_count(df, 0) is True


class TestValidateChecksum:
    def test_matching_checksum(self, sample_df):
        expected = str(sample_df["amount"].sum())
        assert validate_checksum(sample_df, "amount", expected) is True

    def test_mismatched_checksum(self, sample_df):
        assert validate_checksum(sample_df, "amount", "9999.99") is False

    def test_missing_field(self, sample_df):
        assert validate_checksum(sample_df, "nonexistent", "100") is False

    def test_integer_checksum(self, sample_df):
        expected = str(sample_df["customer_id"].sum())  # 1+2+3+4+5 = 15
        assert validate_checksum(sample_df, "customer_id", expected) is True


class TestRunLoadAssurance:
    def test_all_checks_pass(self, sample_df):
        manifest = {
            "record_count": 5,
            "checksum_field": "customer_id",
            "checksum_value": "15",
        }
        result = run_load_assurance(sample_df, manifest)
        assert result["passed"] is True
        assert result["record_count_ok"] is True
        assert result["checksum_ok"] is True
        assert result["actual_record_count"] == 5

    def test_record_count_fails(self, sample_df):
        manifest = {
            "record_count": 99,
            "checksum_field": "customer_id",
            "checksum_value": "15",
        }
        with pytest.raises(LoadAssuranceError):
            run_load_assurance(sample_df, manifest)

    def test_checksum_fails(self, sample_df):
        manifest = {
            "record_count": 5,
            "checksum_field": "customer_id",
            "checksum_value": "9999",
        }
        with pytest.raises(LoadAssuranceError):
            run_load_assurance(sample_df, manifest)
