# Values go in terraform.tfvars (git-ignored; see terraform.tfvars.example).

variable "snowflake_organization" {
  description = "From bootstrap.sql: SELECT CURRENT_ORGANIZATION_NAME()"
  type        = string
}

variable "snowflake_account" {
  description = "From bootstrap.sql: SELECT CURRENT_ACCOUNT_NAME()"
  type        = string
}

variable "snowflake_private_key_path" {
  description = "PKCS#8 private key of TERRAFORM_SVC, outside the repo (e.g. ~/.snowflake/terraform_key.p8)"
  type        = string
}

variable "data_bucket" {
  description = "The pipeline's S3 bucket: terraform -chdir=../main output -raw data_bucket"
  type        = string
}

variable "region" {
  description = "AWS region of the data bucket (and of the Snowflake account)"
  type        = string
  default     = "us-east-2"
}

variable "my_snowflake_user" {
  description = "Your own Snowflake login name, granted the three pipeline roles so you can try them in Snowsight. null to skip."
  type        = string
  default     = null
}
