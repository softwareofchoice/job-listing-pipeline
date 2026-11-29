-- One row per Ashby posting per fetch day.
-- Raw shape: one file per board, {"jobs": [...], "apiVersion": "..."}
with responses as (
    select source, company, dt, json
    from {{ read_raw('ashby') }}
),

postings as (
    select source, company, dt, unnest(json_extract(json, '$.jobs[*]')) as j
    from responses
),

with_salary as (
    -- summaryComponents also lists equity, commission and bonus; only the
    -- Salary component is base pay (ADR-042).
    select
        *,
        list_filter(
            json_extract(j, '$.compensation.summaryComponents[*]'),
            lambda c: json_extract_string(c, '$.compensationType') = 'Salary'
        )[1] as salary
    from postings
)

select
    source || ':' || company || ':' || (j ->> '$.id')        as posting_key,
    source,
    company                                                  as company_slug,
    j ->> '$.id'                                             as posting_id,
    dt,
    {{ clean_title("j ->> '$.title'") }}                                    as title,
    j ->> '$.department'                                     as department,
    j ->> '$.team'                                           as team,
    j ->> '$.location'                                       as location_raw,
    list_sort(list_distinct(list_filter(list_transform(
        [j ->> '$.location'] || json_extract_string(j, '$.secondaryLocations[*].location'), lambda x: nullif(trim(x), '')),
        lambda x: x is not null
    )))                                                        as locations_raw,
    lower(j ->> '$.workplaceType')                           as workplace_type,
    j ->> '$.employmentType'                                 as employment_type,
    (j ->> '$.publishedAt')::timestamptz                     as published_at,
    null::timestamptz                                        as source_updated_at,
    j ->> '$.jobUrl'                                         as posting_url,
    json_extract(salary, '$.minValue')::double               as pay_min,
    json_extract(salary, '$.maxValue')::double               as pay_max,
    upper(json_extract_string(salary, '$.currencyCode'))     as pay_currency,
    case json_extract_string(salary, '$.interval')
        when '1 YEAR'  then 'year'
        when '1 MONTH' then 'month'
        when '1 WEEK'  then 'week'
        when '2 WEEK'  then 'biweek'
        when '1 DAY'   then 'day'
        when '1 HOUR'  then 'hour'
        else lower(json_extract_string(salary, '$.interval'))
    end                                                      as pay_period,
    -- Ashby provides a plain-text version; fall back to cleaning the HTML.
    coalesce(
        {{ normalize_whitespace("j ->> '$.descriptionPlain'") }},
        {{ html_to_text("j ->> '$.descriptionHtml'") }}
    )                                                        as description_text
from with_salary
