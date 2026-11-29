-- Pay that reached the features table (ADR-042) obeys the sanity rules:
-- min <= max, a known period, and a yearly equivalent between 10K and 3M.
select posting_version_key, pay_min, pay_max, pay_period, pay_max_yearly
from {{ ref('int_posting_features') }}
where pay_source is not null
  and (pay_min > pay_max
       or pay_period not in ('year', 'month', 'week', 'biweek', 'day', 'hour')
       or coalesce(pay_max_yearly, pay_min_yearly) not between 10000 and 3000000)
