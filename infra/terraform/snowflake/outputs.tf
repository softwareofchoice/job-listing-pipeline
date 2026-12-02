output "warehouse" {
  value = snowflake_warehouse.jobpipe.name
}

output "database" {
  value = snowflake_database.jobpipe.name
}

output "raw_stage" {
  description = "Try it in Snowsight as JOBPIPE_LOADER: LIST @JOBPIPE.RAW.S3_RAW;"
  value       = snowflake_stage_external_s3.raw.fully_qualified_name
}

output "roles" {
  value = { for k, r in snowflake_account_role.role : k => r.name }
}

output "snowflake_s3_role_arn" {
  description = "The AWS role Snowflake assumes to read raw/"
  value       = aws_iam_role.snowflake_s3_read.arn
}
