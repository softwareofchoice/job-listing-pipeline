# Snowflake foundation for the pipeline (ADR-047, ADR-048).
#
#   JOBPIPE (database)
#     RAW         untyped JSON loaded from S3 with COPY INTO; only LOADER writes
#     ANALYTICS   dbt's production output
#     DEV         dbt development builds
#   JOBPIPE_WH    one X-Small warehouse, suspends after 60 s idle
#   Roles         JOBPIPE_LOADER, JOBPIPE_TRANSFORMER, JOBPIPE_REPORTER
#
# Spending is capped by the account-level resource monitor in bootstrap.sql,
# outside Terraform on purpose.

provider "snowflake" {
  organization_name = var.snowflake_organization
  account_name      = var.snowflake_account
  user              = "TERRAFORM_SVC"
  role              = "TERRAFORM"
  authenticator     = "SNOWFLAKE_JWT"
  private_key       = file(pathexpand(var.snowflake_private_key_path))
}

provider "aws" {
  region = var.region
}

locals {
  roles = {
    loader      = "JOBPIPE_LOADER"      # COPY INTO the RAW schema
    transformer = "JOBPIPE_TRANSFORMER" # dbt: reads RAW, builds ANALYTICS and DEV
    reporter    = "JOBPIPE_REPORTER"    # reads the finished tables only
  }
}

# ---------------------------------------------------------------- compute

resource "snowflake_warehouse" "jobpipe" {
  name                = "JOBPIPE_WH"
  warehouse_size      = "XSMALL" # 1 credit an hour, billed per second while running
  auto_suspend        = 60       # seconds idle before it stops billing
  auto_resume         = "true" # a string in this provider (docs: auto_resume (String))
  initially_suspended = true
  comment             = "Loading, dbt and queries for job-listing-pipeline (ADR-048)"
}

# ---------------------------------------------------------------- storage

resource "snowflake_database" "jobpipe" {
  name    = "JOBPIPE"
  comment = "job-listing-pipeline (ADR-047)"
}

resource "snowflake_schema" "raw" {
  database = snowflake_database.jobpipe.name
  name     = "RAW"
  comment  = "API responses as untyped JSON, loaded unchanged (ADR-002)"
}

resource "snowflake_schema" "analytics" {
  database = snowflake_database.jobpipe.name
  name     = "ANALYTICS"
  comment  = "dbt production target"
}

resource "snowflake_schema" "dev" {
  database = snowflake_database.jobpipe.name
  name     = "DEV"
  comment  = "dbt development target"
}

# ---------------------------------------------------------------- roles

resource "snowflake_account_role" "role" {
  for_each = local.roles
  name     = each.value
  comment  = "job-listing-pipeline: ${each.key} (ADR-048)"
}

# Custom roles report to SYSADMIN, as Snowflake recommends: admins can then
# manage everything these roles create.
resource "snowflake_grant_account_role" "to_sysadmin" {
  for_each         = local.roles
  role_name        = snowflake_account_role.role[each.key].name
  parent_role_name = "SYSADMIN"
}

# Optional: your own login gets the roles, to try them in Snowsight.
resource "snowflake_grant_account_role" "to_me" {
  for_each  = var.my_snowflake_user == null ? {} : local.roles
  role_name = snowflake_account_role.role[each.key].name
  user_name = var.my_snowflake_user
}

# ---------------------------------------------------------------- grants: everyone

resource "snowflake_grant_privileges_to_account_role" "warehouse_usage" {
  for_each          = local.roles
  account_role_name = snowflake_account_role.role[each.key].name
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "WAREHOUSE"
    object_name = snowflake_warehouse.jobpipe.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "database_usage" {
  for_each          = local.roles
  account_role_name = snowflake_account_role.role[each.key].name
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "DATABASE"
    object_name = snowflake_database.jobpipe.name
  }
}

# ---------------------------------------------------------------- grants: LOADER

# Creates and fills the raw tables (it owns them). Nothing else.
resource "snowflake_grant_privileges_to_account_role" "loader_raw" {
  account_role_name = snowflake_account_role.role["loader"].name
  privileges        = ["USAGE", "CREATE TABLE"]
  on_schema {
    schema_name = snowflake_schema.raw.fully_qualified_name
  }
}

resource "snowflake_grant_privileges_to_account_role" "loader_stage" {
  account_role_name = snowflake_account_role.role["loader"].name
  privileges        = ["USAGE"]
  on_schema_object {
    object_type = "STAGE"
    object_name = snowflake_stage_external_s3.raw.fully_qualified_name
  }
}

resource "snowflake_grant_privileges_to_account_role" "loader_file_format" {
  account_role_name = snowflake_account_role.role["loader"].name
  privileges        = ["USAGE"]
  on_schema_object {
    object_type = "FILE FORMAT"
    object_name = snowflake_file_format_json.raw.fully_qualified_name
  }
}

# ---------------------------------------------------------------- grants: TRANSFORMER

# Reads RAW but can't change it: a dbt bug can't damage the raw layer.
resource "snowflake_grant_privileges_to_account_role" "transformer_raw" {
  account_role_name = snowflake_account_role.role["transformer"].name
  privileges        = ["USAGE"]
  on_schema {
    schema_name = snowflake_schema.raw.fully_qualified_name
  }
}

resource "snowflake_grant_privileges_to_account_role" "transformer_raw_tables" {
  for_each          = toset(["all", "future"]) # existing tables, and the ones LOADER creates later
  account_role_name = snowflake_account_role.role["transformer"].name
  privileges        = ["SELECT"]
  on_schema_object {
    dynamic "all" {
      for_each = each.key == "all" ? [1] : []
      content {
        object_type_plural = "TABLES"
        in_schema          = snowflake_schema.raw.fully_qualified_name
      }
    }
    dynamic "future" {
      for_each = each.key == "future" ? [1] : []
      content {
        object_type_plural = "TABLES"
        in_schema          = snowflake_schema.raw.fully_qualified_name
      }
    }
  }
}

# Builds dbt's output: tables and views in ANALYTICS (prod) and DEV.
resource "snowflake_grant_privileges_to_account_role" "transformer_output" {
  for_each = {
    analytics = snowflake_schema.analytics.fully_qualified_name
    dev       = snowflake_schema.dev.fully_qualified_name
  }
  account_role_name = snowflake_account_role.role["transformer"].name
  privileges        = ["USAGE", "CREATE TABLE", "CREATE VIEW"]
  on_schema {
    schema_name = each.value
  }
}

# ---------------------------------------------------------------- grants: REPORTER

resource "snowflake_grant_privileges_to_account_role" "reporter_analytics" {
  account_role_name = snowflake_account_role.role["reporter"].name
  privileges        = ["USAGE"]
  on_schema {
    schema_name = snowflake_schema.analytics.fully_qualified_name
  }
}

# SELECT on what dbt has built and will build, tables and views.
resource "snowflake_grant_privileges_to_account_role" "reporter_objects" {
  for_each = {
    all_tables    = { kind = "all", plural = "TABLES" }
    future_tables = { kind = "future", plural = "TABLES" }
    all_views     = { kind = "all", plural = "VIEWS" }
    future_views  = { kind = "future", plural = "VIEWS" }
  }
  account_role_name = snowflake_account_role.role["reporter"].name
  privileges        = ["SELECT"]
  on_schema_object {
    dynamic "all" {
      for_each = each.value.kind == "all" ? [1] : []
      content {
        object_type_plural = each.value.plural
        in_schema          = snowflake_schema.analytics.fully_qualified_name
      }
    }
    dynamic "future" {
      for_each = each.value.kind == "future" ? [1] : []
      content {
        object_type_plural = each.value.plural
        in_schema          = snowflake_schema.analytics.fully_qualified_name
      }
    }
  }
}
