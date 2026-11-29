{{ config(materialized='table') }}
{#
  One row per job board: is it still worth polling? (ADR-038)

  Every board in config/companies.csv, plus any board that has raw data but
  was since removed from the file. Streaks count ATTEMPTED days only
  (int_board_days), so days the pipeline didn't run are ignored.

  status (first match wins):
    removed        in the raw data, no longer in companies.csv
    inactive       active=false: you switched it off; nothing to do
    never_fetched  in the file but no attempt yet (e.g. added by discovery today)
    dead           not_found on the last N attempted days (board_dead_after_not_found_days),
                   or any failure on the last M (board_dead_after_failed_days)
    failing        the last attempt failed, below those thresholds
    empty          successful but empty on the last K days (board_warn_after_empty_days)
    healthy        otherwise

  Nothing here changes what gets fetched: a dead board is flagged (report,
  warn test) and YOU set active=false in companies.csv, reviewed in git.
#}
with config as (
    select * from {{ ref('stg_config__companies') }}
),

days as (
    select * from {{ ref('int_board_days') }}
),

-- Markers per board: the last day of each kind.
marks as (
    select
        source,
        company_slug,
        min(dt)                                                      as first_attempt_date,
        max(dt)                                                      as last_attempt_date,
        max(dt) filter (where outcome in ('ok', 'empty'))            as last_success_date,
        max(dt) filter (where outcome = 'ok')                        as last_nonempty_date,
        max(dt) filter (where outcome <> 'not_found')                as last_not_not_found_date,
        arg_max(outcome, dt)                                         as last_outcome,
        arg_max(error, dt) filter (where outcome in ('not_found', 'error'))       as last_error,
        arg_max(http_status, dt) filter (where outcome in ('not_found', 'error')) as last_error_http_status
    from days
    group by all
),

-- Trailing streaks: attempted days AFTER the last day that broke the streak.
streaks as (
    select
        m.*,
        count(*) filter (where d.outcome in ('not_found', 'error')
                           and d.dt > coalesce(m.last_success_date, date '0001-01-01'))       as failed_days_in_a_row,
        count(*) filter (where d.outcome = 'not_found'
                           and d.dt > coalesce(m.last_not_not_found_date, date '0001-01-01')) as not_found_days_in_a_row,
        -- failures don't break an empty streak (they tell us nothing); a non-empty success does
        count(*) filter (where d.outcome = 'empty'
                           and d.dt > coalesce(m.last_nonempty_date, date '0001-01-01'))      as empty_days_in_a_row
    from marks as m
    join days as d using (source, company_slug)
    group by all
),

boards as (
    select
        coalesce(c.source, s.source)                 as source,
        coalesce(c.company_slug, s.company_slug)     as company_slug,
        c.company_name,
        c.company_slug is not null                   as in_config,
        coalesce(c.is_active, false)                 as is_active,
        s.first_attempt_date,
        s.last_attempt_date,
        s.last_success_date,
        s.last_outcome,
        s.last_error,
        s.last_error_http_status,
        coalesce(s.failed_days_in_a_row, 0)          as failed_days_in_a_row,
        coalesce(s.not_found_days_in_a_row, 0)       as not_found_days_in_a_row,
        coalesce(s.empty_days_in_a_row, 0)           as empty_days_in_a_row
    from config as c
    full outer join streaks as s
      on s.source = c.source and s.company_slug = c.company_slug
)

select
    *,
    case
        when not in_config                     then 'removed'
        when not is_active                     then 'inactive'
        when last_attempt_date is null         then 'never_fetched'
        when not_found_days_in_a_row >= {{ var('board_dead_after_not_found_days') }} then 'dead'
        when failed_days_in_a_row   >= {{ var('board_dead_after_failed_days') }}    then 'dead'
        when failed_days_in_a_row > 0          then 'failing'
        when empty_days_in_a_row    >= {{ var('board_warn_after_empty_days') }}     then 'empty'
        else 'healthy'
    end                                        as status,
    case
        when not in_config or not is_active or last_attempt_date is null then null
        when not_found_days_in_a_row > 0
            then 'not found (' || coalesce(last_error_http_status::varchar, '?') || ') on the last '
                 || not_found_days_in_a_row || ' attempted day(s)'
        when failed_days_in_a_row > 0
            then 'failed on the last ' || failed_days_in_a_row || ' attempted day(s): ' || coalesce(last_error, '?')
        when empty_days_in_a_row > 0
            then 'no postings on the last ' || empty_days_in_a_row || ' successful day(s)'
    end                                        as status_reason
from boards
