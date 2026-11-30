{{ config(materialized='view') }}
{#
  Your ranked list: current postings that pass BOTH hard filters (job
  function and location, ADR-023) and aren't stale (their board was fetched
  successfully in the last stale_after_days, ADR-038), best score first. This
  is the only place postings are filtered out (ADR-006); everything else is
  in int_posting_scores.

  One row per ROLE, not per posting (ADR-043): boards often post the same
  role once per city. Postings with the same board and the same title
  (lower-cased, whitespace collapsed) form a group. The best-scoring one
  represents it; `also_in` lists where else it's posted and `n_postings` how
  many there are. Grouping happens after the filters, so only copies you'd
  see anyway are folded in. Every posting is still in int_posting_scores and
  the history.
#}
with matches as (
    select
        *,
        source || ':' || company_slug || ':' || lower(trim(regexp_replace(title, '\s+', ' ', 'g'))) as role_key
    from {{ ref('int_posting_scores') }}
    where passes_title and passes_location and not is_stale
),

ranked_in_role as (
    select
        *,
        row_number() over (partition by role_key
                           order by score desc, first_seen_date desc, posting_key) as rank_in_role,
        count(*) over (partition by role_key) as n_postings
    from matches
),

roles as (
    select
        role_key,
        -- other copies' locations, best first; a location shared with the
        -- representative isn't repeated
        list_distinct(list(location_match order by rank_in_role)
                      filter (where rank_in_role > 1)) as other_locations,
        list(posting_key order by rank_in_role)  as group_posting_keys
    from ranked_in_role
    group by 1
)

select
    row_number() over (order by m.score desc, m.first_seen_date desc, m.posting_key) as rank,
    m.score,
    m.company_slug,
    m.title,
    m.location_match,
    m.seniority,
    m.why,
    m.posting_url,
    m.skill_score,
    m.experience_score,
    m.level_score,
    m.freshness_score,
    m.size_score,
    m.employees,          -- company size (ADR-044)
    m.size_status,
    m.matched_skills,
    m.missing_required_skills,
    m.years_min,
    m.first_seen_date,
    -- pay (ADR-042): shown, not scored
    m.pay_label,
    m.pay_source,
    m.pay_note,
    m.pay_min_yearly,
    m.pay_max_yearly,
    m.pay_currency,
    -- grouping (ADR-043)
    m.n_postings,
    coalesce(list_filter(r.other_locations, lambda l: l is distinct from m.location_match), []) as also_in,
    r.group_posting_keys,
    m.posting_key
from ranked_in_role as m
join roles as r using (role_key)
where m.rank_in_role = 1
