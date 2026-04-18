# Ideal Prompt — Iceberg Ingest Framework Deployment

Two versions:
- **V1 (recommended)**: Pseudo-technical — plain English with precise constraints. For someone who understands architecture but doesn't code daily.
- **V2 (original)**: Code-heavy with exact snippets and commands.

---

## V1 — The Prompt (Pseudo-Technical)

> **Goal:** Deploy my `iceberg-ingest-framework` serverless pipeline to AWS using SAM CLI on my Windows machine. The pipeline ingests CSV files into Apache Iceberg tables on S3, registered in Glue Catalog, with Lake Formation permissions for Snowflake access.
>
> **My environment:**
> - Windows PowerShell, AWS region ap-southeast-2, account 335973529503
> - SAM CLI is installed but may not be on PATH in new terminals — refresh PATH from environment variables before running `sam`
> - The repo is at `C:\Users\sowda\Documents\Git\iceberg-ingest-framework`
>
> **Pipeline architecture:**
> 1. A CSV file lands in an S3 landing bucket
> 2. **Trigger Lambda** detects the file and starts a Step Functions execution
> 3. **Glue Python Shell job** reads the CSV, transforms it (adds hashkey + timestamp columns), writes to Iceberg format on S3 using pyiceberg + Glue Catalog
> 4. **Register Lambda** verifies the Iceberg table exists in Glue Catalog, then grants Lake Formation permissions to a Snowflake IAM role
>
> **CRITICAL CONSTRAINTS — read all of these before writing any code:**
>
> ---
>
> ### The Glue Python Shell job is the trickiest part
>
> **Runtime:** Glue Python Shell runs **Python 3.9**. All Python code in the framework must be compatible with 3.9. If you use modern type hints like `dict | None`, you must add `from __future__ import annotations` at the top of every file or it will crash with a SyntaxError.
>
> **Pre-installed packages:** Glue Python Shell comes with **pyarrow 7.0.0** already installed. If you just say "install pyarrow" without a specific version, pip will see the old version and skip the install. You must **explicitly pin `pyarrow==16.1.0`** to force an upgrade. Don't go higher than 16.x — there are no Python 3.9 wheels for pyarrow 17+.
>
> **pyiceberg version:** The latest pyiceberg (0.10+) requires pyarrow 18+, which we can't use. You must **pin `pyiceberg==0.8.1`** which works with pyarrow 16.x. Also, you must install it **with the `[glue]` extras** — write it as `pyiceberg[glue]==0.8.1`. Without the glue extras, pyiceberg won't know how to talk to the Glue Catalog and will throw a "glue support not installed" error.
>
> **How Glue installs packages:** Glue uses a job parameter called `--additional-python-modules` where you list packages separated by commas. **Important: because commas separate packages, you cannot use pip version ranges like `>=14,<17`.** Only use exact pins like `==16.1.0`. The final value should be: `pyarrow==16.1.0,pyiceberg[glue]==0.8.1,pyyaml,jsonschema`
>
> **Framework wheel:** The framework's own code is packaged as a Python wheel and uploaded to S3. It's loaded into the Glue job via `--extra-py-files` (which supports S3 paths). The wheel's `setup.py` must have **empty `install_requires`** — all heavy dependencies are handled by `--additional-python-modules` at runtime, not baked into the wheel.
>
> ---
>
> ### Step Functions cannot read Glue job print output
>
> When Step Functions runs a Glue job using `startJobRun.sync`, it waits for completion and gets back **Glue job metadata** (job ID, run state, execution time, etc). It does **NOT** get any text that the Glue script printed to stdout.
>
> This means: **do NOT design the Register Lambda to expect data like record counts or job IDs from the Glue step's output.** The Register Lambda should get what it needs (config bucket name, pipeline config path) from the **original Trigger Lambda output** that flows through the Step Functions state machine. The Register Lambda then loads the pipeline config from S3 itself.
>
> ---
>
> ### Lake Formation has TWO separate permission layers
>
> This is the most commonly misunderstood part. AWS Lake Formation requires **both**:
>
> 1. **IAM permissions** — normal IAM policy statements that allow calling APIs like `glue:GetTable` or `lakeformation:GrantPermissions`. These are necessary but **not sufficient**.
>
> 2. **Lake Formation data permissions** — separate grants that control who can actually **read/write/describe** specific databases and tables. These are configured as `AWS::LakeFormation::Permissions` resources in CloudFormation.
>
> **Without both layers, you get `AccessDeniedException` even though the IAM policy looks correct.**
>
> **Who needs what:**
> - The **Glue job role** needs LF data permissions to CREATE_TABLE and DESCRIBE the database, plus ALL permissions on tables (so it can create and write Iceberg tables)
> - The **Lambda role** needs LF data permissions to DESCRIBE the database and DESCRIBE + SELECT on tables. It also needs **"grant option"** on those table permissions because the Register Lambda grants access to the Snowflake role — you can only grant permissions you yourself hold with grant option.
>
> Make sure to create **four** Lake Formation permission resources in the template: DB-level and table-level for each of the two roles.
>
> ---
>
> ### boto3 and CloudFormation use different syntax for Lake Formation
>
> In CloudFormation YAML, the principal is nested: `DataLakePrincipal` → `DataLakePrincipalIdentifier`.
>
> In Python boto3 code, the `Principal` parameter takes `DataLakePrincipalIdentifier` **directly** — no outer wrapper. If you nest it like the CloudFormation syntax, boto3 throws a `ParamValidationError`. This is an easy mistake because the two formats look almost identical.
>
> ---
>
> ### Arrow types don't match Iceberg types automatically
>
> When PyArrow reads a CSV or Parquet file, it infers its own types — for example, integers become int64, decimals become float64, and timestamps use nanosecond precision. But the Iceberg schema may define those as int32, decimal(10,2), and microsecond-precision timestamps.
>
> You need **explicit type casting code** that converts the Arrow table's column types to match the Iceberg schema before writing. In particular:
> - Timestamps must be cast from nanoseconds to microseconds
> - The `etl_timestamp` column should use timezone-naive UTC (create it as UTC then strip the timezone info)
> - Use Iceberg's `TimestampType` (not `TimestamptzType`) for the etl_timestamp field
>
> ---
>
> ### Build and deploy workflow
>
> 1. Rebuild the framework wheel and upload to S3 (the Glue scripts bucket `iceberg-ingest-glue-scripts-dev` is manually created, not in CloudFormation)
> 2. Also upload the Glue Python script to S3
> 3. Run `sam build` from the infrastructure directory
> 4. **Clean up the build output** — SAM copies the entire repo into each Lambda's build folder, including folders like `layer/`, `tests/`, `infrastructure/` that aren't needed and bloat the package. Remove these before deploying.
> 5. Run `sam deploy` with `--capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM` (the template creates named IAM roles)
> 6. Test by uploading a CSV to the landing bucket and watching the Step Functions execution
>
> ---
>
> ### Test and verify
>
> After deploying, trigger a test by uploading `test_data.csv` to `s3://iceberg-ingest-landing-bank-core/accounts/data/`. Then:
> - Check Step Functions execution status (the Glue job takes ~60-90 seconds)
> - Verify Iceberg data files appear in `s3://snowflake-aws-iceberg-lab-sowdar/iceberg-data/accounts/`
> - Verify the `accounts` table exists in Glue database `iceberg_lab_db` with table type ICEBERG

---

## V2 — The Prompt (Code-Heavy / Original)

> **Deploy the `iceberg-ingest-framework` to AWS (ap-southeast-2, account 335973529503) using SAM CLI on Windows PowerShell. The pipeline is: S3 upload → Trigger Lambda → Step Functions → Glue Python Shell job → Register Lambda. Below are the critical constraints you MUST follow — they are the result of real deployment failures.**
>
> ### 1. Glue Python Shell Constraints
>
> - **Runtime is Python 3.9.** All framework code must use `from __future__ import annotations` at the top of every file to support `X | None` union type hints. Do NOT use `dict | None` or `list[str] | None` syntax without that import.
> - **Glue Python Shell pre-installs pyarrow 7.0.0.** When you specify `pyarrow==16.1.0` in `--additional-python-modules`, Glue's pip will upgrade it. Do NOT use an unpinned version — pip will see 7.0.0 as "satisfied" and skip the install. Do NOT use pyarrow 17+ because there are no Python 3.9 wheels.
> - **`--additional-python-modules` uses commas as the separator.** This means you CANNOT use pip version range syntax like `>=14.0.0,<17.0` — Glue treats the comma as a package separator. Always use exact pins: `pyarrow==16.1.0`.
> - **pyiceberg and pyarrow version compatibility:** pyiceberg 0.10.0 uses `store_decimal_as_integer` (pyarrow 18+ only). With pyarrow 16.x, you MUST pin `pyiceberg==0.8.1`. pyiceberg 0.8.1 requires `pyarrow >=14.0.0,<19.0.0` so 16.1.0 is compatible.
> - **pyiceberg extras are required:** Use `pyiceberg[glue]==0.8.1`, not bare `pyiceberg==0.8.1`. Without `[glue]`, pyiceberg raises `NotInstalledError: AWS glue support not installed`. The bracket syntax works in Glue's `--additional-python-modules`.
> - **The final `--additional-python-modules` value must be:** `pyarrow==16.1.0,pyiceberg[glue]==0.8.1,pyyaml,jsonschema`
> - **The framework wheel** is deployed via `--extra-py-files` pointing to an S3 path. `--additional-python-modules` does NOT support S3 paths for wheels.
> - **`setup.py` must have `install_requires=[]`** (empty). All heavy deps are installed by Glue's `--additional-python-modules`. If you list them in setup.py, the wheel install will fail trying to resolve them.
> - **`setup.py` must have `python_requires=">=3.9"`.**
>
> ### 2. Step Functions ↔ Glue Integration
>
> - **`glue:startJobRun.sync` does NOT return stdout.** It returns Glue job metadata (JobRunState, ExecutionTime, etc.), NOT any `print()` output from the Glue script. Do NOT design the Register Lambda to expect `job_id`, `record_count`, or `load_assurance` from the Glue step output. The Register Lambda must get everything it needs from the event input that was passed through from the Trigger Lambda (specifically: `config_bucket` and `pipeline_config_key`), then re-load the pipeline config from S3 itself.
> - **The Step Functions state machine** should pass the Trigger Lambda output directly to both the Glue job AND the Register Lambda using `ResultPath` so both have access to `config_bucket`, `pipeline_config_key`, `source_bucket`, `data_key`, etc.
>
> ### 3. Lake Formation Permissions (TWO layers — this is critical)
>
> AWS Lake Formation has TWO independent permission layers. Both must be granted or you get `AccessDeniedException`:
>
> - **IAM policies** (on the role): Grant API-level access like `glue:GetTable`, `lakeformation:GrantPermissions`. These go in the role's policy document.
> - **Lake Formation data permissions** (on the data): Grant data-level access like `DESCRIBE`, `SELECT`, `CREATE_TABLE` on specific databases/tables. These are separate CloudFormation resources of type `AWS::LakeFormation::Permissions`.
>
> **You need Lake Formation data permissions for BOTH roles:**
>
> a) **Glue job role** needs:
>    - `CREATE_TABLE` + `DESCRIBE` on the database
>    - `ALL` on all tables in the database (for Iceberg table create/write)
>
> b) **Lambda execution role** needs:
>    - `DESCRIBE` on the database (for `ensure_database_exists()`)
>    - `DESCRIBE` + `SELECT` on all tables, **with `PermissionsWithGrantOption`** for `DESCRIBE` + `SELECT` (because the Register Lambda calls `lakeformation:GrantPermissions` to grant access to the Snowflake role — you can only grant permissions you yourself have with grant option)
>
> **Template snippet for all 4 LF resources:**
> ```yaml
> GlueJobLakeFormationDBPermissions:
>   Type: AWS::LakeFormation::Permissions
>   Properties:
>     DataLakePrincipal:
>       DataLakePrincipalIdentifier: !GetAtt GlueJobRole.Arn
>     Permissions: [CREATE_TABLE, DESCRIBE]
>     Resource:
>       DatabaseResource:
>         Name: !Ref GlueDatabase
>
> GlueJobLakeFormationTablePermissions:
>   Type: AWS::LakeFormation::Permissions
>   Properties:
>     DataLakePrincipal:
>       DataLakePrincipalIdentifier: !GetAtt GlueJobRole.Arn
>     Permissions: [ALL]
>     Resource:
>       TableResource:
>         DatabaseName: !Ref GlueDatabase
>         TableWildcard: {}
>
> LambdaLakeFormationDBPermissions:
>   Type: AWS::LakeFormation::Permissions
>   Properties:
>     DataLakePrincipal:
>       DataLakePrincipalIdentifier: !GetAtt LambdaExecutionRole.Arn
>     Permissions: [DESCRIBE]
>     Resource:
>       DatabaseResource:
>         Name: !Ref GlueDatabase
>
> LambdaLakeFormationTablePermissions:
>   Type: AWS::LakeFormation::Permissions
>   Properties:
>     DataLakePrincipal:
>       DataLakePrincipalIdentifier: !GetAtt LambdaExecutionRole.Arn
>     Permissions: [DESCRIBE, SELECT]
>     PermissionsWithGrantOption: [DESCRIBE, SELECT]
>     Resource:
>       TableResource:
>         DatabaseName: !Ref GlueDatabase
>         TableWildcard: {}
> ```
>
> ### 4. boto3 Lake Formation API — Principal Format
>
> When calling `lakeformation.grant_permissions()` in Python code:
> ```python
> # CORRECT:
> lf.grant_permissions(
>     Principal={"DataLakePrincipalIdentifier": role_arn},
>     ...
> )
>
> # WRONG — causes ParamValidationError:
> lf.grant_permissions(
>     Principal={"DataLakePrincipal": {"DataLakePrincipalIdentifier": role_arn}},
>     ...
> )
> ```
> The `Principal` parameter takes `DataLakePrincipalIdentifier` directly — NOT nested under `DataLakePrincipal`. The nesting is a CloudFormation-only syntax.
>
> ### 5. Arrow ↔ Iceberg Type Casting
>
> PyArrow reads CSV/Parquet with its own inferred types (int64, float64, timestamp[ns]). PyIceberg schemas use different types (int32, decimal, timestamp[us]). If you don't cast, you get schema mismatch errors.
>
> - Implement a `_cast_arrow_to_iceberg_schema()` function that maps each Arrow column to the target Iceberg type before calling `table.overwrite()`.
> - Use `TimestampType()` (not `TimestamptzType()`) for `etl_timestamp` in the Iceberg schema, and make the datetime value timezone-naive: `datetime.now(timezone.utc).replace(tzinfo=None)`.
> - Arrow timestamp precision must be microseconds (`us`), not nanoseconds (`ns`). Cast with `pa.timestamp("us")`.
>
> ### 6. SAM Build/Deploy on Windows
>
> - SAM CLI is installed at `C:\Users\sowda\AppData\Roaming\Python\Python313\Scripts\sam.exe`. In new terminals, run `$env:PATH = [Environment]::GetEnvironmentVariable("PATH","Machine") + ";" + [Environment]::GetEnvironmentVariable("PATH","User")` before using `sam`.
> - After `sam build`, clean up the build artifacts for Lambda functions to avoid exceeding the 250MB limit:
>   ```powershell
>   $functions = @("TriggerFunction", "RegisterFunction")
>   foreach ($fn in $functions) {
>     $buildDir = ".aws-sam\build\$fn"
>     foreach ($d in @("layer","layer-light",".github","infrastructure","tests","step_functions","glue_jobs",".git","__pycache__","pipelines","dist","build")) {
>       Remove-Item -Recurse -Force "$buildDir\$d" -ErrorAction SilentlyContinue
>     }
>     foreach ($f in @("setup.py","requirements.txt","requirements-layer.txt","requirements-lambda.txt","README.md",".gitignore",".samignore","framework.zip")) {
>       Remove-Item -Force "$buildDir\$f" -ErrorAction SilentlyContinue
>     }
>   }
>   ```
> - Always remove `.aws-sam` before rebuilding: `Remove-Item -Recurse -Force .aws-sam -ErrorAction SilentlyContinue`
> - Deploy command: `sam deploy --stack-name iceberg-ingest-framework-dev --region ap-southeast-2 --capabilities CAPABILITY_IAM CAPABILITY_NAMED_IAM --resolve-s3 --parameter-overrides "Environment=dev" "Region=ap-southeast-2" --no-confirm-changeset --force-upload`
> - The Glue scripts bucket (`iceberg-ingest-glue-scripts-dev`) is manually created and NOT managed by CloudFormation. You must upload the wheel and Glue script to it manually.
>
> ### 7. Glue Script Upload
>
> Before deploying, rebuild and upload the framework wheel and Glue script:
> ```powershell
> cd C:\Users\sowda\Documents\Git\iceberg-ingest-framework
> Remove-Item -Recurse -Force dist,build -ErrorAction SilentlyContinue
> python setup.py bdist_wheel
> aws s3 cp dist\iceberg_ingest_framework-1.0.0-py3-none-any.whl s3://iceberg-ingest-glue-scripts-dev/ --region ap-southeast-2
> aws s3 cp glue_jobs\process_job.py s3://iceberg-ingest-glue-scripts-dev/glue_jobs/ --region ap-southeast-2
> ```

---

## Error Catalog — What Went Wrong and Why

| # | Error | Root Cause | Fix | Category |
|---|-------|-----------|-----|----------|
| 1 | Lambda package exceeds 250MB | pyarrow + pyiceberg in Lambda layer | Moved processing to Glue Python Shell job | Architecture |
| 2 | `SyntaxError: unsupported operand type(s) for \|` | `dict \| None` type hints on Python 3.9 | Added `from __future__ import annotations` to all files | Python version |
| 3 | pyarrow not upgrading from 7.0.0 in Glue | Unpinned pyarrow — pip sees 7.0.0 as satisfied | Pin `pyarrow==16.1.0` explicitly | Glue pip behavior |
| 4 | `TypeError: __cinit__() got unexpected keyword argument 'store_decimal_as_integer'` | pyiceberg 0.10.0 uses pyarrow 18+ API | Pin `pyiceberg==0.8.1` | Version compat |
| 5 | `NotInstalledError: AWS glue support not installed` | Bare `pyiceberg` missing glue extras | Use `pyiceberg[glue]==0.8.1` | Missing extras |
| 6 | `KeyError: 'job_id'` in Register Lambda | Glue `startJobRun.sync` returns job metadata, not stdout | Simplified handler to load config from S3 instead | SFN integration |
| 7 | `AccessDeniedException: Required Describe on iceberg_lab_db` | Lambda role had IAM permissions but no LF data permissions | Added `AWS::LakeFormation::Permissions` resources for Lambda role | Lake Formation |
| 8 | `ParamValidationError: Unknown parameter in Principal: "DataLakePrincipal"` | boto3 `Principal` takes `DataLakePrincipalIdentifier` directly, not nested | Changed `{"DataLakePrincipal": {"DataLakePrincipalIdentifier": arn}}` → `{"DataLakePrincipalIdentifier": arn}` | boto3 API |
| 9 | Arrow → Iceberg schema mismatch | PyArrow infers int64/float64/timestamp[ns]; Iceberg expects int32/decimal/timestamp[us] | Added `_cast_arrow_to_iceberg_schema()` function | Type casting |
| 10 | Timestamp precision error | Arrow timestamp[ns] vs Iceberg timestamp[us] | Cast to `pa.timestamp("us")`, use tz-naive datetime | Type casting |
| 11 | Lake Formation AccessDenied when deleting stale tables | Admin user lacked LF DROP permission on tables created by Glue role | Granted ALL LF permissions to admin user via CLI | Lake Formation |
| 12 | `sam` not found in terminal | SAM CLI not on PATH in new PowerShell sessions | Refresh PATH from environment variables | Windows/tooling |

---

## Key Lessons for Future Prompts

1. **Always specify runtime versions and their constraints.** "Glue Python Shell uses Python 3.9" would have prevented errors 2, 3, 4.
2. **State the exact dependency versions that work together.** Don't let the agent pick versions — specify `pyarrow==16.1.0` + `pyiceberg[glue]==0.8.1`.
3. **Describe the data flow between Step Functions states.** "Glue startJobRun.sync returns job metadata, not print output" prevents error 6.
4. **Explicitly mention Lake Formation's dual permission model.** IAM ≠ LF data permissions. Both are needed. Most people and AI agents only think about IAM.
5. **Provide working boto3 API call formats.** CloudFormation syntax differs from boto3 syntax for the same service (error 8).
6. **Include type casting requirements.** Arrow type inference doesn't match Iceberg schemas — casting code is required.
7. **Document the build toolchain quirks.** PATH issues, post-build cleanup steps, manual bucket creation — these cost time on every iteration.
