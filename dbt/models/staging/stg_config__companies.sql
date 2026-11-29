{#
  The control table for ingestion (ADR-005), read straight from
  config/companies.csv so health can tell "switched off" from "broken".
  Not a dbt seed: the file lives in config/, is edited by hand and appended
  by discovery, and ingest reads it directly.
#}
select
    trim(company_slug)                    as company_slug,
    trim(company_name)                    as company_name,
    trim(source)                          as source,
    lower(trim(active)) = 'true'          as is_active,   -- same rule as ingest.load_companies
    trim(discovered_via)                  as discovered_via
from read_csv('{{ var("companies_csv") }}', header = true, all_varchar = true)
