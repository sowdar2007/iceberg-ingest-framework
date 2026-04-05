"""Pipeline configuration loader and validator.

Loads YAML pipeline definitions and validates them against the expected schema.
"""

import yaml
import jsonschema

PIPELINE_SCHEMA = {
    "type": "object",
    "required": ["pipeline"],
    "properties": {
        "pipeline": {
            "type": "object",
            "required": ["name", "source_system", "table_name", "target", "schema", "load_assurance"],
            "properties": {
                "name": {"type": "string"},
                "source_system": {"type": "string"},
                "table_name": {"type": "string"},
                "target": {
                    "type": "object",
                    "required": ["database", "table", "s3_path"],
                    "properties": {
                        "database": {"type": "string"},
                        "table": {"type": "string"},
                        "s3_path": {"type": "string"},
                    },
                },
                "schema": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["name", "type"],
                        "properties": {
                            "name": {"type": "string"},
                            "type": {"type": "string"},
                        },
                    },
                },
                "load_assurance": {
                    "type": "object",
                    "required": ["record_count", "checksum_field"],
                    "properties": {
                        "record_count": {"type": "boolean"},
                        "checksum_field": {"type": "string"},
                    },
                },
                "permissions": {
                    "type": "object",
                    "properties": {
                        "iam_role_arn": {"type": "string"},
                        "grants": {
                            "type": "array",
                            "items": {"type": "string"},
                        },
                    },
                },
            },
        },
    },
}


def load_pipeline_config(yaml_path: str) -> dict:
    """Load and validate a pipeline YAML configuration file."""
    with open(yaml_path, "r") as f:
        config = yaml.safe_load(f)
    validate_pipeline_config(config)
    return config


def load_pipeline_config_from_string(yaml_string: str) -> dict:
    """Load and validate a pipeline config from a YAML string."""
    config = yaml.safe_load(yaml_string)
    validate_pipeline_config(config)
    return config


def validate_pipeline_config(config: dict) -> None:
    """Validate pipeline config against the JSON schema. Raises on invalid."""
    jsonschema.validate(instance=config, schema=PIPELINE_SCHEMA)


def load_common_config(yaml_path: str) -> dict:
    """Load shared/common configuration (S3 bucket, Glue DB, IAM roles, etc.)."""
    with open(yaml_path, "r") as f:
        return yaml.safe_load(f)


def merge_configs(common: dict, pipeline: dict) -> dict:
    """Merge common config defaults into pipeline config.

    Pipeline-level values take precedence over common defaults.
    """
    merged = {**common}
    pipe = pipeline["pipeline"]

    if "target" in merged and "target" in pipe:
        merged_target = {**merged["target"], **pipe["target"]}
        pipe["target"] = merged_target

    if "permissions" in merged and "permissions" not in pipe:
        pipe["permissions"] = merged["permissions"]

    merged["pipeline"] = pipe
    return merged
