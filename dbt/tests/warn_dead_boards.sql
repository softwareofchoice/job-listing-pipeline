{{ config(severity='warn', warn_if='>0') }}
-- Boards that look gone or broken (ADR-038). A warning, not an error: the
-- build and the report still go ahead, but dbt_build shows WARN until you
-- set active=false for them in config/companies.csv (or they recover).
select source, company_slug, status, status_reason, last_success_date
from {{ ref('int_board_health') }}
where status in ('dead', 'empty')
