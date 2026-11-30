-- One row per Diffbot lookup (ADR-044): what was asked, and the best match.
-- Raw shape (Diffbot docs, verified in ADR-045):
--   {"version": 3, "hits": 1, "data": [{"score": 0.70, "esscore": ..., "entity": {...}}], ...}
-- data[0] is the best match (size=1 by default), and its entity "can be null
-- if no entity was found", so only entries WITH an entity count as hits.
-- Fields are read explicitly (schema on read, ADR-011).
with responses as (
    select company, dt, json as r from {{ read_enrichment('response.json.gz') }}
),

metadata as (
    select company, dt, json as m from {{ read_enrichment('_metadata.json') }}
)

select
    company                                                         as company_slug,
    dt                                                              as looked_up_on,
    json_extract_string(m, '$.lookup_param')                        as lookup_param,
    json_extract_string(m, '$.lookup_value')                        as lookup_value,
    json_extract_string(m, '$.company_name')                        as company_name,
    json_extract(m, '$.http_status')::int                           as http_status,
    coalesce(len(list_filter(json_extract(r, '$.data[*].entity'),
                             lambda e: e is not null and json_type(e) <> 'NULL')), 0) as n_hits,
    json_extract(r, '$.data[0].score')::double                      as match_score,
    json_extract_string(r, '$.data[0].entity.name')                 as matched_name,
    json_extract_string(r, '$.data[0].entity.homepageUri')          as matched_homepage,
    json_extract(r, '$.data[0].entity.nbEmployees')::double         as nb_employees,
    json_extract(r, '$.data[0].entity.nbEmployeesMin')::double      as nb_employees_min,
    json_extract(r, '$.data[0].entity.nbEmployeesMax')::double      as nb_employees_max
from metadata
join responses using (company, dt)
