"""AWS Secrets Manager integration.

Provides a simple interface to retrieve secrets used by the framework,
such as database credentials, API keys, or configuration overrides.
"""

import json
import logging

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)

_secrets_cache: dict[str, str] = {}


def get_secret(secret_name: str, region: str = "ap-southeast-2") -> dict:
    """Retrieve a secret from AWS Secrets Manager.

    Returns the parsed JSON secret value. Caches results for the
    lifetime of the Lambda execution context.
    """
    if secret_name in _secrets_cache:
        return json.loads(_secrets_cache[secret_name])

    client = boto3.client("secretsmanager", region_name=region)

    try:
        response = client.get_secret_value(SecretId=secret_name)
    except ClientError as e:
        logger.error("Failed to retrieve secret '%s': %s", secret_name, e)
        raise

    secret_string = response["SecretString"]
    _secrets_cache[secret_name] = secret_string
    logger.info("Retrieved secret '%s'", secret_name)
    return json.loads(secret_string)


def get_secret_string(secret_name: str, region: str = "ap-southeast-2") -> str:
    """Retrieve a secret as a raw string (not parsed as JSON)."""
    if secret_name in _secrets_cache:
        return _secrets_cache[secret_name]

    client = boto3.client("secretsmanager", region_name=region)

    try:
        response = client.get_secret_value(SecretId=secret_name)
    except ClientError as e:
        logger.error("Failed to retrieve secret '%s': %s", secret_name, e)
        raise

    secret_string = response["SecretString"]
    _secrets_cache[secret_name] = secret_string
    return secret_string


def clear_cache() -> None:
    """Clear the secrets cache. Useful for testing."""
    _secrets_cache.clear()
