# Iceberg Ingest Framework

Serverless data ingestion framework for loading source files into AWS S3 as Apache Iceberg tables, registered in AWS Glue Catalog with Lake Formation permissions, and queryable via Snowflake.

## Architecture

```
CSV + Manifest → S3 Landing Zone → S3 Event → Lambda → Step Functions
  Step 1: Load Assurance (record count + checksum)
  Step 2: Transform (CSV → Parquet + hashkey + etl_timestamp)
  Step 3: Iceberg Write (to S3 target)
  Step 4: Register in Glue Catalog + Lake Formation permissions
```

## Components

- **framework/** — Core reusable modules (config, load assurance, transform, Iceberg write, Glue registration, Lake Formation permissions, metadata store)
- **lambda_handlers/** — AWS Lambda entry points
- **step_functions/** — AWS Step Functions state machine definition
- **infrastructure/** — SAM/CloudFormation templates

## Deployment

```bash
cd infrastructure
bash deploy.sh <environment> <region>
```

## Pipeline Setup

Pipelines are defined in the companion repo `iceberg-ingest-pipelines` using YAML configuration files.
