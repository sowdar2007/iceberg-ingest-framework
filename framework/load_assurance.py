"""Load assurance checks.

Validates incoming data files against their manifest using:
  - Record count: number of rows in the CSV must match manifest.record_count
  - Checksum: sum of a specified numeric field must match manifest.checksum_value
"""

import hashlib
import logging
from decimal import Decimal

import pandas as pd

logger = logging.getLogger(__name__)


class LoadAssuranceError(Exception):
    """Raised when load assurance checks fail."""


def validate_record_count(df: pd.DataFrame, expected_count: int) -> bool:
    """Check that the DataFrame row count matches the expected count."""
    actual_count = len(df)
    if actual_count != expected_count:
        logger.error(
            "Record count mismatch: expected %d, got %d", expected_count, actual_count
        )
        return False
    logger.info("Record count check passed: %d rows", actual_count)
    return True


def validate_checksum(df: pd.DataFrame, checksum_field: str, expected_checksum: str) -> bool:
    """Validate the checksum of a specified field.

    Computes the sum of the checksum_field column and compares it
    to the expected value from the manifest.
    """
    if checksum_field not in df.columns:
        logger.error("Checksum field '%s' not found in data columns: %s", checksum_field, list(df.columns))
        return False

    actual_sum = Decimal(str(df[checksum_field].sum()))
    expected = Decimal(str(expected_checksum))

    if actual_sum != expected:
        logger.error(
            "Checksum mismatch on field '%s': expected %s, got %s",
            checksum_field, expected, actual_sum,
        )
        return False
    logger.info("Checksum check passed on field '%s': %s", checksum_field, actual_sum)
    return True


def run_load_assurance(df: pd.DataFrame, manifest: dict) -> dict:
    """Run all load assurance checks.

    Args:
        df: The loaded data as a pandas DataFrame.
        manifest: Manifest dict with keys: record_count, checksum_field, checksum_value.

    Returns:
        dict with keys: passed (bool), record_count_ok, checksum_ok,
                        actual_record_count, expected_record_count,
                        actual_checksum, expected_checksum

    Raises:
        LoadAssuranceError: If any check fails.
    """
    expected_count = manifest["record_count"]
    checksum_field = manifest["checksum_field"]
    expected_checksum = manifest["checksum_value"]

    record_count_ok = validate_record_count(df, expected_count)

    checksum_ok = validate_checksum(df, checksum_field, expected_checksum)

    actual_count = len(df)
    actual_checksum = str(df[checksum_field].sum()) if checksum_field in df.columns else None

    result = {
        "passed": record_count_ok and checksum_ok,
        "record_count_ok": record_count_ok,
        "checksum_ok": checksum_ok,
        "actual_record_count": actual_count,
        "expected_record_count": expected_count,
        "actual_checksum": actual_checksum,
        "expected_checksum": str(expected_checksum),
    }

    if not result["passed"]:
        raise LoadAssuranceError(f"Load assurance failed: {result}")

    return result
