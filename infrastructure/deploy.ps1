# Deploy the Iceberg Ingest Framework infrastructure
#
# Usage: .\deploy.ps1 <environment> [region]
#   environment: dev | staging | prod
#   region: AWS region (default: ap-southeast-2)

param(
    [Parameter(Mandatory=$true)]
    [ValidateSet("dev", "staging", "prod")]
    [string]$Environment,

    [string]$Region = "ap-southeast-2"
)

$ErrorActionPreference = "Stop"

# Refresh PATH to pick up any recently added directories
$env:PATH = [Environment]::GetEnvironmentVariable("PATH", "Machine") + ";" + [Environment]::GetEnvironmentVariable("PATH", "User")

$StackName = "iceberg-ingest-framework-$Environment"
$TemplateFile = "template.yaml"

Write-Host "============================================"
Write-Host "Deploying Iceberg Ingest Framework"
Write-Host "  Environment: $Environment"
Write-Host "  Region:      $Region"
Write-Host "  Stack:       $StackName"
Write-Host "============================================"

# Build Lambda layer
Write-Host "Building Lambda layer..."
$LayerDir = "..\layer\python"
New-Item -ItemType Directory -Path $LayerDir -Force | Out-Null
python -m pip install -r ..\requirements-layer.txt -t $LayerDir --quiet
if ($LASTEXITCODE -ne 0) { throw "pip install failed" }
Write-Host "Layer built at $LayerDir"

# Validate template
Write-Host "Validating CloudFormation template..."
sam validate --template-file $TemplateFile --region $Region
if ($LASTEXITCODE -ne 0) { throw "SAM validate failed" }

# Build SAM application
Write-Host "Building SAM application..."
sam build --template-file $TemplateFile --region $Region
if ($LASTEXITCODE -ne 0) { throw "SAM build failed" }

# Remove bloated directories from function build artifacts
# The layer/ dir gets copied into function packages but shouldn't be — deps come from the FrameworkLayer
Write-Host "Cleaning build artifacts..."
$buildDir = ".aws-sam\build"
$functions = @("TriggerFunction", "ProcessFunction", "RegisterFunction")
$removeDirs = @("layer", ".github", "infrastructure", "tests", "step_functions", ".git")
foreach ($func in $functions) {
    foreach ($dir in $removeDirs) {
        $dirPath = Join-Path (Join-Path $buildDir $func) $dir
        if (Test-Path $dirPath) {
            Remove-Item $dirPath -Recurse -Force
            Write-Host "  Removed $dir/ from $func"
        }
    }
}

# Deploy
Write-Host "Deploying stack $StackName..."
sam deploy `
    --stack-name $StackName `
    --region $Region `
    --capabilities CAPABILITY_NAMED_IAM `
    --parameter-overrides "Environment=$Environment" "Region=$Region" `
    --resolve-s3 `
    --no-confirm-changeset `
    --no-fail-on-empty-changeset
if ($LASTEXITCODE -ne 0) { throw "SAM deploy failed" }

Write-Host "============================================"
Write-Host "Deployment complete!"
Write-Host "============================================"

# Print outputs
aws cloudformation describe-stacks `
    --stack-name $StackName `
    --region $Region `
    --query "Stacks[0].Outputs" `
    --output table
