{#
  One row per board per day on which ingest TRIED to fetch it, with the
  day's outcome (ADR-038):

    ok         a successful fetch with postings
    empty      a successful fetch with zero postings ([] is a valid answer)
    not_found  every attempt that day got 404/410: the board likely moved or closed
    error      any other failure (5xx, timeout, bad JSON): usually transient

  A day with no attempt at all (the pipeline didn't run) has no row, so a
  laptop that was off never counts against a board. Several runs on one day
  collapse into one outcome; any success wins.
#}
with successes as (
    select source, company_slug, dt, max(n_postings) as n_postings
    from {{ ref('stg_raw__fetches') }}
    group by all
),

failures as (
    select
        source,
        company_slug,
        dt,
        bool_and(coalesce(http_status, 0) in (404, 410))    as all_not_found,
        arg_max(error, run_id)                              as error,        -- latest run's message
        arg_max(http_status, run_id)                        as http_status
    from {{ ref('stg_raw__runs') }}
    where status <> 'ok'
    group by all
)

select
    coalesce(s.source, f.source)                 as source,
    coalesce(s.company_slug, f.company_slug)     as company_slug,
    coalesce(s.dt, f.dt)                         as dt,
    case
        when s.dt is not null and s.n_postings = 0 then 'empty'
        when s.dt is not null                      then 'ok'
        when f.all_not_found                       then 'not_found'
        else 'error'
    end                                          as outcome,
    s.n_postings,
    case when s.dt is null then f.http_status end as http_status,
    case when s.dt is null then f.error end       as error
from successes as s
full outer join failures as f
  on f.source = s.source and f.company_slug = s.company_slug and f.dt = s.dt
