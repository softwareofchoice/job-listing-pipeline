# Terraform: Snowflake foundation (steps 0 and 1 of ADR-047)

Creates, in your Snowflake account and AWS account (ADR-048):

| What | Name | Purpose |
|---|---|---|
| Warehouse | `JOBPIPE_WH` | X-Small, suspends after 60 s idle |
| Database / schemas | `JOBPIPE.RAW`, `.ANALYTICS`, `.DEV` | raw JSON / dbt prod / dbt dev |
| Roles | `JOBPIPE_LOADER`, `JOBPIPE_TRANSFORMER`, `JOBPIPE_REPORTER` | load RAW / run dbt / read results |
| Storage integration | `JOBPIPE_S3_RAW` | Snowflake's way into `s3://<bucket>/raw/` |
| AWS IAM role | `jobpipe-snowflake-s3-read` | what Snowflake assumes: read `raw/`, nothing else |
| Stage + file format | `JOBPIPE.RAW.S3_RAW`, `RAW_JSON_GZ` | what `COPY INTO` will read (step 2) |

Not created here, on purpose: the **resource monitor** (spending cap) and
**Terraform's own login**. Both are in `bootstrap.sql`, run once by hand.

## Prerequisites

- Terraform >= 1.10, the AWS CLI, and `openssl`.
- The `main` stack applied (this stack reads from its bucket).
- Your **admin** AWS credentials, as for `main` (see `../README.md`). Not a
  shell where `.env` was sourced.

## First-time setup

**1. A key pair for Terraform's Snowflake user**, stored outside the repo:

```bash
mkdir -p ~/.snowflake && chmod 700 ~/.snowflake
```

```bash
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out ~/.snowflake/terraform_key.p8 -nocrypt
```

```bash
chmod 600 ~/.snowflake/terraform_key.p8 && openssl rsa -in ~/.snowflake/terraform_key.p8 -pubout 2>/dev/null | grep -v -- '-----' | tr -d '\n'; echo
```

The last command prints the public key on one line, ready to paste. The
private key is unencrypted, protected by file permissions only, which is
fine for a laptop. In production it would live in a secrets manager.

**2. Run `bootstrap.sql`** in a Snowsight worksheet, as ACCOUNTADMIN, with the
public key pasted in. It shows your organization and account names (needed
next), checks the region (`AWS_US_EAST_2`), creates the resource monitor,
and creates the `TERRAFORM` role and `TERRAFORM_SVC` user. Also turn on email
notifications for your own user (Snowsight > your profile), so the monitor's
75% warning reaches you.

**3. Configure and apply:**

```bash
cd infra/terraform/snowflake
cp terraform.tfvars.example terraform.tfvars   # fill in the four values
cp ../main/backend.hcl backend.hcl             # same state bucket, different key
terraform -chdir=../main output -raw data_bucket   # -> data_bucket in terraform.tfvars
```

```bash
terraform init -backend-config=backend.hcl
```

```bash
terraform plan    # read it: roughly 30 resources to create
```

```bash
terraform apply
```

**4. Check that Snowflake can read S3.** In Snowsight:

```sql
USE ROLE JOBPIPE_LOADER;
USE WAREHOUSE JOBPIPE_WH;
LIST @JOBPIPE.RAW.S3_RAW PATTERN = '.*source=lever/.*response[.]json[.]gz';

-- read one file straight from S3, without loading it
SELECT METADATA$FILENAME, ARRAY_SIZE($1) AS postings
FROM @JOBPIPE.RAW.S3_RAW (PATTERN => '.*source=lever/.*response[.]json[.]gz')
LIMIT 5;
```

If `LIST` fails with an AWS "not authorized to perform sts:AssumeRole" error
right after `apply`, wait a minute: new IAM roles take a moment to be usable
everywhere.

**5. AWS budget alert:** in `../main/terraform.tfvars` set
`budget_alert_email = "you@example.com"`, then `terraform -chdir=../main apply`.

## Day to day

- Changes: edit, then `terraform plan` and `terraform apply`.
- Spending: Snowsight > Admin > Cost management, or
  `SELECT * FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY ORDER BY START_TIME DESC;`
- Raising the cap: `ALTER RESOURCE MONITOR JOBPIPE_MONITOR SET CREDIT_QUOTA = 20;`
  as ACCOUNTADMIN (and record why in an ADR).

## Removing it

`terraform destroy` removes everything above, including the RAW, ANALYTICS
and DEV schemas and their data. The resource monitor and `TERRAFORM_SVC` stay,
since bootstrap.sql made them.
