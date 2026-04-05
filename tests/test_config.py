"""Tests for the config module."""

import pytest
from jsonschema import ValidationError

from framework.config import (
    load_pipeline_config_from_string,
    validate_pipeline_config,
)


VALID_CONFIG = """
pipeline:
  name: customers
  source_system: BANK_CORE
  table_name: customers
  target:
    database: iceberg_lab_db
    table: customers
    s3_path: s3://snowflake-aws-iceberg-lab-sowdar/iceberg-data/customers/
  schema:
    - name: customer_id
      type: int
    - name: first_name
      type: string
  load_assurance:
    record_count: true
    checksum_field: customer_id
  permissions:
    iam_role_arn: arn:aws:iam::335973529503:role/SnowflakeIcebergRole
    grants:
      - SELECT
      - DESCRIBE
"""


class TestValidateConfig:
    def test_valid_config(self):
        config = load_pipeline_config_from_string(VALID_CONFIG)
        assert config["pipeline"]["name"] == "customers"

    def test_missing_required_field(self):
        bad_config = """
pipeline:
  name: test
  source_system: SRC
"""
        with pytest.raises(ValidationError):
            load_pipeline_config_from_string(bad_config)

    def test_missing_pipeline_key(self):
        with pytest.raises(ValidationError):
            validate_pipeline_config({"not_pipeline": {}})
