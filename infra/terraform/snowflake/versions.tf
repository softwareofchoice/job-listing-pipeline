terraform {
  required_version = ">= 1.10"

  required_providers {
    snowflake = {
      source  = "snowflakedb/snowflake"
      version = "~> 2.24" # every resource used here is stable (not preview) in 2.24
    }
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # Same state bucket as ../main (ADR-033), different key. Bucket and region
  # come from backend.hcl (git-ignored; copy main/backend.hcl):
  #   terraform init -backend-config=backend.hcl
  backend "s3" {
    key          = "jobpipe/snowflake.tfstate"
    encrypt      = true
    use_lockfile = true
  }
}
