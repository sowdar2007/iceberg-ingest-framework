"""Tests for the metadata store module.

These tests mock DynamoDB to avoid requiring AWS credentials.
"""

import pytest
from unittest.mock import patch, MagicMock

from framework.metadata_store import (
    create_job_record,
    update_job_success,
    update_job_failure,
    get_job_record,
    _sanitize_for_dynamodb,
)
from decimal import Decimal


class TestSanitizeForDynamodb:
    def test_converts_floats(self):
        result = _sanitize_for_dynamodb({"amount": 1.5, "name": "test"})
        assert result["amount"] == Decimal("1.5")
        assert result["name"] == "test"

    def test_nested_dict(self):
        result = _sanitize_for_dynamodb({"outer": {"inner": 2.5}})
        assert result["outer"]["inner"] == Decimal("2.5")

    def test_list_values(self):
        result = _sanitize_for_dynamodb([1.1, 2.2])
        assert result == [Decimal("1.1"), Decimal("2.2")]

    def test_no_floats(self):
        data = {"a": 1, "b": "hello", "c": True}
        result = _sanitize_for_dynamodb(data)
        assert result == data


class TestCreateJobRecord:
    @patch("framework.metadata_store.get_dynamodb_table")
    def test_creates_record(self, mock_get_table):
        mock_table = MagicMock()
        mock_get_table.return_value = mock_table

        job_id = create_job_record(
            pipeline_name="customers",
            source_file="s3://bucket/customers/data/file.csv",
            target_table="iceberg_lab_db.customers",
        )

        assert job_id is not None
        mock_table.put_item.assert_called_once()
        item = mock_table.put_item.call_args[1]["Item"]
        assert item["pipeline_name"] == "customers"
        assert item["status"] == "RUNNING"


class TestUpdateJobSuccess:
    @patch("framework.metadata_store.get_dynamodb_table")
    def test_updates_success(self, mock_get_table):
        mock_table = MagicMock()
        mock_get_table.return_value = mock_table

        update_job_success(
            job_id="test-123",
            record_count=100,
            load_assurance_details={"passed": True, "record_count_ok": True},
        )

        mock_table.update_item.assert_called_once()
        call_kwargs = mock_table.update_item.call_args[1]
        assert call_kwargs["ExpressionAttributeValues"][":status"] == "SUCCESS"
        assert call_kwargs["ExpressionAttributeValues"][":count"] == 100


class TestUpdateJobFailure:
    @patch("framework.metadata_store.get_dynamodb_table")
    def test_updates_failure(self, mock_get_table):
        mock_table = MagicMock()
        mock_get_table.return_value = mock_table

        update_job_failure(
            job_id="test-456",
            error_message="Record count mismatch",
        )

        mock_table.update_item.assert_called_once()
        call_kwargs = mock_table.update_item.call_args[1]
        assert call_kwargs["ExpressionAttributeValues"][":status"] == "FAILED"
