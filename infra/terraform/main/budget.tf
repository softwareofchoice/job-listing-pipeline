# Spending guardrail on the AWS side (ADR-048). Snowflake has its own: the
# resource monitor in ../snowflake/bootstrap.sql. A budget only ALERTS; it
# never stops anything. Together the two cap the project under the $50 a
# month of ADR-047.
#
# Off until you set an address (in terraform.tfvars, git-ignored):
#   budget_alert_email = "you@example.com"
# The address is personal, not secret, but stays out of git anyway.

variable "budget_alert_email" {
  description = "Where AWS sends budget alerts. null = no budget."
  type        = string
  default     = null
}

variable "monthly_budget_usd" {
  description = "Monthly AWS cost that triggers alerts"
  type        = number
  default     = 20
}

resource "aws_budgets_budget" "monthly" {
  count        = var.budget_alert_email == null ? 0 : 1
  name         = "jobpipe-monthly"
  budget_type  = "COST"
  limit_amount = tostring(var.monthly_budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  # Actual spend passes 80% of the budget...
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_alert_email]
  }

  # ...or AWS forecasts the month will end above it.
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.budget_alert_email]
  }
}
