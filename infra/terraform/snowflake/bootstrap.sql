-- One-time Snowflake setup, run BY HAND as ACCOUNTADMIN in a Snowsight
-- worksheet (ADR-048). Terraform can't create the user it logs in as, and
-- the spending guardrail deliberately lives outside Terraform, so a
-- Terraform mistake can never remove it.
--
-- Before running: generate the key pair (see README.md) and paste the PUBLIC
-- key below, without the BEGIN/END lines and without line breaks.

USE ROLE ACCOUNTADMIN;

-- 0. Check: the account should be in AWS us-east-2, next to the S3 bucket.
SELECT CURRENT_ORGANIZATION_NAME() AS organization_name,   -- -> snowflake_organization in terraform.tfvars
       CURRENT_ACCOUNT_NAME()      AS account_name,        -- -> snowflake_account
       CURRENT_REGION()            AS region;              -- expect AWS_US_EAST_2

-- 1. Spending guardrail (step 0). An ACCOUNT-level monitor covers every
--    warehouse, including ones created later. 15 credits a month is about
--    $30 on Standard in US regions; together with the AWS budget alert this
--    stays under the $50 a month of ADR-047.
--      75%  : email the account admins (turn on notifications for your user:
--             Snowsight > your profile > Notifications)
--      100% : suspend warehouses once running queries finish
--      110% : suspend immediately, cancelling running queries
CREATE RESOURCE MONITOR IF NOT EXISTS JOBPIPE_MONITOR
  WITH CREDIT_QUOTA = 15
       FREQUENCY = MONTHLY
       START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 75 PERCENT DO NOTIFY
           ON 100 PERCENT DO SUSPEND
           ON 110 PERCENT DO SUSPEND_IMMEDIATE;
ALTER ACCOUNT SET RESOURCE_MONITOR = JOBPIPE_MONITOR;

-- 2. Terraform's role: creates databases and warehouses (SYSADMIN), roles and
--    grants (SECURITYADMIN), and the S3 storage integration (CREATE
--    INTEGRATION, normally ACCOUNTADMIN-only). It does NOT get ACCOUNTADMIN.
CREATE ROLE IF NOT EXISTS TERRAFORM COMMENT = 'Used by infra/terraform/snowflake (ADR-048)';
GRANT ROLE SYSADMIN TO ROLE TERRAFORM;
GRANT ROLE SECURITYADMIN TO ROLE TERRAFORM;
GRANT CREATE INTEGRATION ON ACCOUNT TO ROLE TERRAFORM;
GRANT ROLE TERRAFORM TO ROLE ACCOUNTADMIN;   -- so you, as admin, see what it creates

-- 3. Terraform's login: a SERVICE user (no password, no interactive login),
--    authenticated with a key pair.
CREATE USER IF NOT EXISTS TERRAFORM_SVC
  TYPE = SERVICE
  DEFAULT_ROLE = TERRAFORM
  RSA_PUBLIC_KEY = '<paste the public key here>'
  COMMENT = 'Terraform for job-listing-pipeline (ADR-048)';
GRANT ROLE TERRAFORM TO USER TERRAFORM_SVC;

-- Check: RSA_PUBLIC_KEY_FP should show a fingerprint.
DESCRIBE USER TERRAFORM_SVC;
