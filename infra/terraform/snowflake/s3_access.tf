# Snowflake reading the pipeline's S3 raw/ prefix (ADR-048).
#
# How it works: Snowflake has its own AWS identity (an IAM user per account).
# A storage integration tells Snowflake "assume this role of mine". The role
# trusts exactly that Snowflake identity, and only with the external ID
# Snowflake generated, which guards against the "confused deputy" problem
# (another Snowflake customer naming your role).
#
# The two sides reference each other: the integration needs the role's ARN,
# and the role's trust policy needs the integration's IAM user and external
# ID. The ARN is built from the account ID and the role NAME, both known up
# front, so Terraform can create the integration first, then the role. No
# dependency cycle, one apply.

data "aws_caller_identity" "current" {}

locals {
  snowflake_role_name = "jobpipe-snowflake-s3-read"
  snowflake_role_arn  = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${local.snowflake_role_name}"
  raw_url             = "s3://${var.data_bucket}/raw/"
  integration         = one(snowflake_storage_integration_aws.s3_raw.describe_output)
}

resource "snowflake_storage_integration_aws" "s3_raw" {
  name                      = "JOBPIPE_S3_RAW"
  enabled                   = true
  storage_provider          = "S3"
  storage_aws_role_arn      = local.snowflake_role_arn
  storage_allowed_locations = [local.raw_url] # raw/ only: not curated/, not the state bucket
  comment                   = "Read-only access to the pipeline's raw/ prefix (ADR-048)"
}

resource "aws_iam_role" "snowflake_s3_read" {
  name        = local.snowflake_role_name
  description = "Assumed by Snowflake (integration JOBPIPE_S3_RAW) to read s3://${var.data_bucket}/raw/"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { AWS = local.integration.iam_user_arn }
      Condition = { StringEquals = { "sts:ExternalId" = local.integration.external_id } }
    }]
  })
}

resource "aws_iam_role_policy" "snowflake_s3_read" {
  name = "read-raw"
  role = aws_iam_role.snowflake_s3_read.id

  # Read and list raw/ only. No write, no delete: COPY INTO never needs them.
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = "arn:aws:s3:::${var.data_bucket}/raw/*"
      },
      {
        Effect    = "Allow"
        Action    = ["s3:ListBucket"]
        Resource  = "arn:aws:s3:::${var.data_bucket}"
        Condition = { StringLike = { "s3:prefix" = ["raw/*"] } }
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetBucketLocation"]
        Resource = "arn:aws:s3:::${var.data_bucket}"
      },
    ]
  })
}

# How COPY INTO reads a raw file: gzipped JSON (ADR-010), kept whole as one
# value per file. Greenhouse and Ashby files are objects, Lever's are arrays;
# strip_outer_array = false keeps a Lever array as ONE row, like
# read_json_objects with format='auto' does in DuckDB. Unnesting happens in
# dbt, as today.
resource "snowflake_file_format_json" "raw" {
  database          = snowflake_database.jobpipe.name
  schema            = snowflake_schema.raw.name
  name              = "RAW_JSON_GZ"
  compression       = "GZIP"
  strip_outer_array = "false"
  comment           = "One gzipped API response per file (ADR-010)"
}

resource "snowflake_stage_external_s3" "raw" {
  database            = snowflake_database.jobpipe.name
  schema              = snowflake_schema.raw.name
  name                = "S3_RAW"
  url                 = local.raw_url
  storage_integration = snowflake_storage_integration_aws.s3_raw.name
  comment             = "s3://<bucket>/raw/ via JOBPIPE_S3_RAW (ADR-048)"

  file_format {
    format_name = snowflake_file_format_json.raw.fully_qualified_name
  }

  # The role must exist before anyone lists the stage; this makes `apply`
  # finish only once both sides are in place.
  depends_on = [aws_iam_role_policy.snowflake_s3_read]
}
