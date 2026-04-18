from __future__ import annotations

"""Lake Formation permissions manager.

Grants and manages Lake Formation data permissions for IAM roles
to access Iceberg tables registered in the Glue Catalog.
"""

import logging

import boto3

logger = logging.getLogger(__name__)

DEFAULT_GRANTS = ["SELECT", "DESCRIBE"]


def get_lf_client(region: str = "ap-southeast-2"):
    return boto3.client("lakeformation", region_name=region)


def grant_table_permissions(
    database: str,
    table_name: str,
    iam_role_arn: str,
    grants: list[str] | None = None,
    catalog_id: str = "335973529503",
    region: str = "ap-southeast-2",
) -> None:
    """Grant Lake Formation permissions on a table to an IAM role.

    Args:
        database: Glue database name.
        table_name: Glue table name.
        iam_role_arn: IAM role ARN to grant permissions to.
        grants: List of permissions (default: SELECT, DESCRIBE).
        catalog_id: AWS account ID / Glue catalog ID.
        region: AWS region.
    """
    lf = get_lf_client(region)
    permissions = grants or DEFAULT_GRANTS

    lf.grant_permissions(
        Principal={"DataLakePrincipalIdentifier": iam_role_arn},
        Resource={
            "Table": {
                "CatalogId": catalog_id,
                "DatabaseName": database,
                "Name": table_name,
            }
        },
        Permissions=permissions,
    )
    logger.info(
        "Granted %s on %s.%s to %s", permissions, database, table_name, iam_role_arn
    )


def verify_permissions(
    database: str,
    table_name: str,
    iam_role_arn: str,
    catalog_id: str = "335973529503",
    region: str = "ap-southeast-2",
) -> list[str]:
    """Check what Lake Formation permissions an IAM role has on a table."""
    lf = get_lf_client(region)

    response = lf.get_effective_permissions_for_path(
        CatalogId=catalog_id,
        ResourceArn=f"arn:aws:glue:{region}:{catalog_id}:table/{database}/{table_name}",
    )

    granted = []
    for perm in response.get("Permissions", []):
        principal = perm.get("Principal", {}).get("DataLakePrincipalIdentifier", "")
        if principal == iam_role_arn:
            granted.extend(perm.get("Permissions", []))
    return granted


def grant_pipeline_permissions(pipeline_config: dict, region: str = "ap-southeast-2") -> None:
    """Grant permissions based on a pipeline configuration.

    Reads target database/table and permissions block from the pipeline config.
    """
    pipe = pipeline_config["pipeline"]
    target = pipe["target"]
    perms = pipe.get("permissions", {})

    iam_role_arn = perms.get("iam_role_arn", "arn:aws:iam::335973529503:role/SnowflakeIcebergRole")
    grants = perms.get("grants", DEFAULT_GRANTS)

    grant_table_permissions(
        database=target["database"],
        table_name=target["table"],
        iam_role_arn=iam_role_arn,
        grants=grants,
        region=region,
    )
