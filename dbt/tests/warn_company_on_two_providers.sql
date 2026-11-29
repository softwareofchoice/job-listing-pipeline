{{ config(severity='warn', warn_if='>0') }}
-- The same company on two job-board providers (ADR-043) would list its jobs
-- twice, under two posting keys that can't be grouped by board. It doesn't
-- happen today; this warns if discovery ever adds such a pair, so you can
-- switch one off in config/companies.csv. Names are compared with case and
-- punctuation removed.
select
    lower(regexp_replace(company_name, '[^a-zA-Z0-9]', '', 'g')) as company,
    list(source || ':' || company_slug order by source)            as boards
from {{ ref('stg_config__companies') }}
where is_active
group by 1
having count(distinct source) > 1
