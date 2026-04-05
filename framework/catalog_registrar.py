"""Glue Catalog registrar.

Registers and updates Iceberg tables in the AWS Glue Data Catalog.
When using PyIceberg with the Glue catalog backend, table creation
automatically registers in Glue. This module provides additional
utilities for table metadata management.
"""

import logging

import boto3

logger = logging.getLogger(__name__)


def get_glue_client(region: str = "ap-southeast-2"):
    return boto3.client("glue", region_name=region)


def table_exists(database: str, table_name: str, region: str = "ap-southeast-2") -> bool:
    """Check if a table exists in the Glue catalog."""
    glue = get_glue_client(region)
    try:
        glue.get_table(DatabaseName=database, Name=table_name)
        return True
    except glue.exceptions.EntityNotFoundException:
        return False


def get_table_metadata(database: str, table_name: str, region: str = "ap-southeast-2") -> dict:
    """Retrieve table metadata from Glue catalog."""
    glue = get_glue_client(region)
    response = glue.get_table(DatabaseName=database, Name=table_name)
    return response["Table"]


def ensure_database_exists(database: str, region: str = "ap-southeast-2") -> None:
    """Create the Glue database if it doesn't already exist."""
    glue = get_glue_client(region)
    try:
        glue.get_database(Name=database)
        logger.info("Glue database '%s' already exists", database)
    except glue.exceptions.EntityNotFoundException:
        glue.create_database(
            DatabaseInput={
                "Name": database,
                "Description": f"Iceberg ingest database: {database}",
            }
        )
        logger.info("Created Glue database '%s'", database)


def update_table_description(
    database: str, table_name: str, description: str, region: str = "ap-southeast-2"
) -> None:
    """Update the description of a Glue table."""
    glue = get_glue_client(region)
    table = glue.get_table(DatabaseName=database, Name=table_name)["Table"]

    table_input = {k: v for k, v in table.items() if k != "DatabaseName" and k != "CreateTime" and k != "UpdateTime" and k != "CreatedBy" and k != "IsRegisteredWithLakeFormation" and k != "CatalogId" and k != "VersionId"}
    table_input["Description"] = description

    glue.update_table(DatabaseName=database, TableInput=table_input)
    logger.info("Updated description for %s.%s", database, table_name)
