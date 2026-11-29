-- One row per Lever posting per fetch day.
-- Raw shape: a bare JSON array, so format='array' yields one row per posting.
with postings as (
    select source, company, dt, json as j
    from {{ read_raw('lever', format='array') }}
),

with_text as (
    select
        *,
        -- descriptionPlain leaves out the "lists" (requirements, responsibilities),
        -- which is where most skills are mentioned, so stitch them back in.
        concat_ws(chr(10),
            j ->> '$.descriptionPlain',
            array_to_string(list_transform(
                json_extract(j, '$.lists[*]'),
                lambda l: concat_ws(chr(10), l ->> '$.text', {{ html_to_text("l ->> '$.content'") }})
            ), chr(10)),
            j ->> '$.additionalPlain'
        ) as full_text
    from postings
)

select
    source || ':' || company || ':' || (j ->> '$.id')              as posting_key,
    source,
    company                                                        as company_slug,
    j ->> '$.id'                                                   as posting_id,
    dt,
    {{ clean_title("j ->> '$.text'") }}                                           as title,
    j ->> '$.categories.department'                                as department,
    j ->> '$.categories.team'                                      as team,
    j ->> '$.categories.location'                                  as location_raw,
    coalesce(
        list_sort(list_distinct(list_filter(list_transform(json_extract_string(j, '$.categories.allLocations[*]'), lambda x: nullif(trim(x), '')), lambda x: x is not null))),
        list_filter([j ->> '$.categories.location'], lambda x: x is not null)
    )                                                              as locations_raw,
    lower(nullif(j ->> '$.workplaceType', 'unspecified'))          as workplace_type,
    j ->> '$.categories.commitment'                                as employment_type,
    -- Lever timestamps are epoch milliseconds
    to_timestamp((j ->> '$.createdAt')::bigint / 1000)             as published_at,
    null::timestamptz                                              as source_updated_at,
    j ->> '$.hostedUrl'                                            as posting_url,
    -- Structured pay (ADR-042): salaryRange, when the company publishes it.
    json_extract(j, '$.salaryRange.min')::double                   as pay_min,
    json_extract(j, '$.salaryRange.max')::double                   as pay_max,
    upper(json_extract_string(j, '$.salaryRange.currency'))        as pay_currency,
    case json_extract_string(j, '$.salaryRange.interval')
        when 'per-year-salary'  then 'year'
        when 'per-month-salary' then 'month'
        when 'per-week-salary'  then 'week'
        when 'bi-week-salary'   then 'biweek'
        when 'per-day-wage'     then 'day'
        when 'per-hour-wage'    then 'hour'
        else json_extract_string(j, '$.salaryRange.interval')       -- unknown: keep as-is
    end                                                            as pay_period,
    {{ normalize_whitespace('full_text') }}                        as description_text
from with_text
