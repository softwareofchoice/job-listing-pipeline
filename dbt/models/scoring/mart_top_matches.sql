{{ config(materialized='view') }}
{#
  Your ranked list: current postings that pass BOTH hard filters (job
  function and location, ADR-023) and aren't stale (their board was fetched
  successfully in the last stale_after_days, ADR-038), best score first. This
  is the only place postings are filtered out (ADR-006); everything else is
  in int_posting_scores.
#}
select
    row_number() over (order by score desc, first_seen_date desc, posting_key) as rank,
    score,
    company_slug,
    title,
    location_match,
    seniority,
    why,
    posting_url,
    skill_score,
    experience_score,
    level_score,
    freshness_score,
    matched_skills,
    missing_required_skills,
    years_min,
    first_seen_date,
    -- pay (ADR-042): shown, not scored
    pay_label,
    pay_source,
    pay_note,
    pay_min_yearly,
    pay_max_yearly,
    pay_currency,
    posting_key
from {{ ref('int_posting_scores') }}
where passes_title and passes_location and not is_stale
