{{ config(materialized='table') }}
{#
  Pay per posting version (ADR-042). For display only: it doesn't change the
  score (ADR-006: noisy inputs rank or inform, they don't filter).

    pay_source = 'structured'   the provider's own field (Lever salaryRange,
                                Ashby Salary component), read in staging
               = 'text'         a "$X - $Y" range found in the description,
                                used only when there's no structured pay
               = null           no pay found

  Amounts are kept in the posting's own period (pay_period: year, month,
  week, biweek, day, hour), plus a yearly equivalent for comparing.

  Sanity rules, recorded in pay_note so nothing changes silently:
    * a non-yearly amount that would annualize to over 3M but is itself a
      plausible salary was almost certainly entered with the wrong interval
      (seen: $290K-$322K "bi-weekly"): treated as yearly
    * anything that annualizes to under 10K is a placeholder (seen:
      $0.00-$0.01 an hour): dropped
  Text-only note: how many ranges were found (pay tiers by location are
  common; the span covers all of them). Not flagged: on-target earnings
  (OTE, includes commission). Databricks and Anthropic say "salary range for
  non-commissionable roles or on-target earnings for commissionable roles"
  in EVERY posting, so a mention of OTE says nothing about the role.
#}
{% set periods_per_year = {'year': 1, 'month': 12, 'week': 52, 'biweek': 26, 'day': 260, 'hour': 2080} %}
{% set min_yearly = 10000 %}
{% set max_yearly = 3000000 %}

{#- One amount: "150,000", "150,000.00", "150K", "150.5k". The range needs a
    "$" on the first amount; the second may repeat it. Yearly-looking amounts
    only (a comma group or a K), so "$45 - $60 an hour" isn't misread. -#}
{% set amount = "(\\d{1,3}(?:,\\d{3})+(?:\\.\\d{1,2})?|\\d{2,3}(?:\\.\\d{1,2})?\\s?[kK])" %}
{% set range_re = "\\$\\s?" ~ amount ~ "\\s*(?:-|–|—|to)\\s*(?:USD\\s*)?\\$?\\s?" ~ amount ~ "(?:\\s*(USD|CAD|AUD|SGD|NZD))?" %}

with versions as (
    select
        posting_key || ':v' || version_number as posting_version_key,
        pay_min, pay_max, pay_currency, pay_period, description_text
    from {{ ref('int_postings__scd2') }}
),

structured as (
    select
        posting_version_key,
        pay_min,
        pay_max,
        pay_currency,
        pay_period,
        coalesce(pay_max, pay_min) * case pay_period
            {% for p, n in periods_per_year.items() %}when '{{ p }}' then {{ n }} {% endfor %}
        end as max_yearly_as_given
    from versions
    where coalesce(pay_max, pay_min) > 0
),

structured_checked as (
    select
        posting_version_key,
        pay_min,
        pay_max,
        pay_currency,
        case
            when pay_period <> 'year' and max_yearly_as_given > {{ max_yearly }}
                 and coalesce(pay_max, pay_min) between {{ min_yearly }} and {{ max_yearly }} then 'year'
            else pay_period
        end as pay_period,
        case
            when pay_period <> 'year' and max_yearly_as_given > {{ max_yearly }}
                 and coalesce(pay_max, pay_min) between {{ min_yearly }} and {{ max_yearly }}
                then 'period corrected: given as ' || pay_period || ', amount is yearly'
        end as pay_note,
        max_yearly_as_given
    from structured
),

structured_valid as (
    -- still implausible after the period check (a placeholder like $0.01 an
    -- hour): counts as no structured pay, so the text can still supply it
    select *
    from structured_checked
    where coalesce(pay_max, pay_min) * case pay_period
        {% for p, n in periods_per_year.items() %}when '{{ p }}' then {{ n }} {% endfor %}
    end between {{ min_yearly }} and {{ max_yearly }}
),

text_ranges as (
    select
        posting_version_key,
        regexp_extract_all(description_text, '{{ range_re }}', 1) as lows,
        regexp_extract_all(description_text, '{{ range_re }}', 2) as highs,
        list_filter(regexp_extract_all(description_text, '{{ range_re }}', 3), lambda c: c <> '') as codes
    from versions
    where posting_version_key not in (select posting_version_key from structured_valid)
      and regexp_matches(description_text, '{{ range_re }}')
),

text_amounts as (
    -- every range, as numbers; implausible ones (a typo, a bonus) are dropped
    select posting_version_key, lo, hi, codes
    from (
        select
            posting_version_key,
            {{ pay_to_number('unnest(lows)') }}  as lo,
            {{ pay_to_number('unnest(highs)') }} as hi,
            codes
        from text_ranges
    )
    where lo > 0 and hi >= lo and lo >= {{ min_yearly }} and hi <= {{ max_yearly }}
),

text_pay as (
    select
        posting_version_key,
        min(lo)                         as pay_min,
        max(hi)                         as pay_max,
        -- a currency code next to the amounts, if any ("$180,000 - $247,500 USD")
        any_value(codes[1])             as pay_currency,
        'year'                          as pay_period,
        case when count(*) > 1
             then count(*) || ' ranges in text (span of all)' end   as pay_note
    from text_amounts
    group by 1
)

select
    v.posting_version_key,
    coalesce(s.pay_min, t.pay_min)                                       as pay_min,
    coalesce(s.pay_max, t.pay_max)                                       as pay_max,
    coalesce(s.pay_currency, t.pay_currency)                             as pay_currency,
    coalesce(s.pay_period, t.pay_period)                                 as pay_period,
    case when s.posting_version_key is not null then 'structured'
         when t.posting_version_key is not null then 'text' end          as pay_source,
    coalesce(s.pay_note, t.pay_note,
             case when s.posting_version_key is null and sc.posting_version_key is not null
                  then 'structured pay ignored: implausible amount' end)  as pay_note,
    coalesce(s.pay_min, t.pay_min) * case coalesce(s.pay_period, t.pay_period)
        {% for p, n in periods_per_year.items() %}when '{{ p }}' then {{ n }} {% endfor %}
    end                                                                  as pay_min_yearly,
    coalesce(s.pay_max, t.pay_max) * case coalesce(s.pay_period, t.pay_period)
        {% for p, n in periods_per_year.items() %}when '{{ p }}' then {{ n }} {% endfor %}
    end                                                                  as pay_max_yearly
from versions as v
left join structured_valid as s
  on s.posting_version_key = v.posting_version_key
left join structured_checked as sc
  on sc.posting_version_key = v.posting_version_key
left join text_pay as t
  on t.posting_version_key = v.posting_version_key
