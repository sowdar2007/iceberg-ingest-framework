#!/bin/bash
# Deploy the Iceberg Ingest Framework infrastructure
#
# Usage: bash deploy.sh <environment> [region]
#   environment: dev | staging | prod
#   region: AWS region (default: ap-southeast-2)

set -euo pipefail

ENVIRONMENT="${1:?Usage: deploy.sh <environment> [region]}"
REGION="${2:-ap-southeast-2}"
STACK_NAME="iceberg-ingest-framework-${ENVIRONMENT}"
TEMPLATE_FILE="template.yaml"

echo "============================================"
echo "Deploying Iceberg Ingest Framework"
echo "  Environment: ${ENVIRONMENT}"
echo "  Region:      ${REGION}"
echo "  Stack:       ${STACK_NAME}"
echo "============================================"

# Build Lambda layer
echo "Building Lambda layer..."
LAYER_DIR="../layer/python"
mkdir -p "${LAYER_DIR}"
python -m pip install -r ../requirements-layer.txt -t "${LAYER_DIR}" --quiet
echo "Layer built at ${LAYER_DIR}"

# Validate template
echo "Validating CloudFormation template..."
sam validate --template-file "${TEMPLATE_FILE}" --region "${REGION}"

# Build SAM application
echo "Building SAM application..."
sam build --template-file "${TEMPLATE_FILE}" --region "${REGION}"

# Deploy
echo "Deploying stack ${STACK_NAME}..."
sam deploy \
  --stack-name "${STACK_NAME}" \
  --region "${REGION}" \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    "Environment=${ENVIRONMENT}" \
    "Region=${REGION}" \
  --resolve-s3 \
  --no-confirm-changeset \
  --no-fail-on-empty-changeset

echo "============================================"
echo "Deployment complete!"
echo "============================================"

# Print outputs
aws cloudformation describe-stacks \
  --stack-name "${STACK_NAME}" \
  --region "${REGION}" \
  --query "Stacks[0].Outputs" \
  --output table
