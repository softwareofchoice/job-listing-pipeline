{#
  One row per board per ingest run, from the run manifests (ADR-038):
  data/raw/_runs/dt=<date>/run_<id>.json.

  stg_raw__fetches only sees SUCCESSFUL fetches (ingest writes no partition
  for a failure). The manifests are the only record of failed attempts, so
  board health needs both: attempts here, successes there.
#}
with runs as (
    select
        dt,
        json ->> '$.run_id'                            as run_id,
        unnest(cast(json -> '$.results' as json[]))    as r
    from read_json_objects(
        '{{ var("raw_root") }}/_runs/dt=*/run_*.json',
        format = 'auto',
        hive_partitioning = true
    )
)

select
    dt,
    run_id,
    r ->> '$.source'                       as source,
    r ->> '$.company'                      as company_slug,
    r ->> '$.status'                       as status,       -- 'ok' or 'failed'
    (r ->> '$.http_status')::int           as http_status,  -- null: no response (timeout, DNS)
    (r ->> '$.n_postings')::int            as n_postings,
    r ->> '$.error'                        as error
from runs
