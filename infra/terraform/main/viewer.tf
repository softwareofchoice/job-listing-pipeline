# The job-pipeline-viewer's own IAM user (ADR-040): it may run read-only
# Athena queries over the curated tables and nothing else.
#
# Like the pipeline user (ADR-032), its access key is created by hand with
# the AWS CLI, NOT here, so the secret never lands in the Terraform state.

resource "aws_iam_user" "viewer" {
  name = "jobpipe-viewer"
  path = "/jobpipe/"
}

locals {
  athena_results_prefix = "athena-results"
  glue_arn_prefix       = "arn:aws:glue:${var.region}:${data.aws_caller_identity.current.account_id}"
}

data "aws_iam_policy_document" "viewer" {
  # Queries may only run in the jobpipe workgroup, so the 1 GB scan cap and
  # the enforced result location (ADR-037) always apply.
  statement {
    sid = "RunQueriesInJobpipeWorkgroup"
    actions = [
      "athena:StartQueryExecution",
      "athena:GetQueryExecution",
      "athena:GetQueryResults",
      "athena:StopQueryExecution",
      "athena:GetWorkGroup",
    ]
    resources = [aws_athena_workgroup.jobpipe.arn]
  }

  # Athena reads table definitions from Glue on the caller's behalf. Read
  # only: no CreateTable, UpdateTable, DeleteTable.
  statement {
    sid = "ReadCuratedCatalog"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:GetPartition",
      "glue:GetPartitions",
    ]
    resources = [
      "${local.glue_arn_prefix}:catalog",
      aws_glue_catalog_database.jobpipe.arn,
      "${local.glue_arn_prefix}:table/${aws_glue_catalog_database.jobpipe.name}/*",
    ]
  }

  # Athena also reads the Parquet files with the caller's permissions.
  statement {
    sid       = "ListCuratedAndResults"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.data.arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values = flatten([
        for p in [local.curated_prefix, local.athena_results_prefix] : ["${p}/", "${p}/*"]
      ])
    }
  }

  statement {
    sid       = "BucketLocation"
    actions   = ["s3:GetBucketLocation"]
    resources = [aws_s3_bucket.data.arn]
  }

  statement {
    sid       = "ReadCurated"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.data.arn}/${local.curated_prefix}/*"]
  }

  # Athena writes each query's result CSV here as the caller, and
  # GetQueryResults reads it back. The lifecycle rule expires them in 7 days.
  statement {
    sid = "WriteQueryResults"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${aws_s3_bucket.data.arn}/${local.athena_results_prefix}/*"]
  }
}

resource "aws_iam_policy" "viewer" {
  name        = "jobpipe-viewer-athena-ro"
  path        = "/jobpipe/"
  description = "jobpipe viewer: read-only Athena queries over the curated tables"
  policy      = data.aws_iam_policy_document.viewer.json
}

resource "aws_iam_user_policy_attachment" "viewer" {
  user       = aws_iam_user.viewer.name
  policy_arn = aws_iam_policy.viewer.arn
}

output "viewer_user" {
  description = "Create its access key with: aws iam create-access-key --user-name <this>"
  value       = aws_iam_user.viewer.name
}
