{{ config(materialized='table') }}
{#
  Employee count per company, from its latest successful Diffbot lookup
  (ADR-044), with the reason it was trusted or not.

    size_status = 'matched_domain'   looked up by company_domain, and the
                                     match's homepage is that domain
                = 'matched_name'     no domain; looked up by name, the names
                                     match and the score is high enough
                = 'no_match'         Diffbot found nothing
                = 'rejected_*'       found something we don't trust
                = 'no_count'         trusted, but it has no employee count
  Only 'matched_*' rows have `employees`; everything else is unknown size,
  which scores neutral (ADR-044).

  employees: Diffbot's estimate (nbEmployees), or the middle of its min/max
  bounds when only those are given.
#}

with latest as (
    select *
    from {{ ref('stg_diffbot__organizations') }}
    where http_status = 200
    qualify row_number() over (partition by company_slug order by looked_up_on desc) = 1
),

judged as (
    select
        *,
        {{ norm_host('matched_homepage') }} as matched_host,
        coalesce(nb_employees, round((nb_employees_min + nb_employees_max) / 2)) as estimate,
        case
            when n_hits = 0 then 'no_match'
            when lookup_param = 'url'
                 and not ({{ norm_host('matched_homepage') }} = lookup_value
                          or {{ norm_host('matched_homepage') }} like '%.' || lookup_value
                          or lookup_value like '%.' || {{ norm_host('matched_homepage') }})
                then 'rejected_other_domain'
            when lookup_param = 'name' and {{ norm_name('matched_name') }} <> {{ norm_name('lookup_value') }}
                then 'rejected_other_name'
            when lookup_param = 'name' and coalesce(match_score, 0) < {{ var('size_min_name_match_score') }}
                then 'rejected_low_score'
            when coalesce(nb_employees, nb_employees_min, nb_employees_max) is null then 'no_count'
            when lookup_param = 'url' then 'matched_domain'
            else 'matched_name'
        end as size_status
    from latest
)

select
    company_slug,
    case when size_status like 'matched_%' then estimate end   as employees,
    case when size_status like 'matched_%' then nb_employees_min end as employees_min,
    case when size_status like 'matched_%' then nb_employees_max end as employees_max,
    size_status,
    looked_up_on,
    lookup_param,
    lookup_value,
    matched_name,
    matched_host,
    match_score
from judged
