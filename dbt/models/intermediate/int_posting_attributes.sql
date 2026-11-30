{{ config(
    materialized='incremental',
    incremental_strategy='append',
    on_schema_change='fail',
) }}
{#
  The full tracked attributes, ONCE per (posting_key, attributes_hash), i.e.
  once per version of a posting instead of once per day (ADR-041). SCD2 joins
  here to fill in each version's title, description and so on.

  Incremental: only (posting, hash) pairs that int_posting_observations has
  and this table doesn't yet. The raw window to parse is worked out from the
  earliest day such a pair was seen, so it's self-correcting: if a build
  failed halfway, the next one picks up where this table left off.

  Append-only: a version's attributes never change (the hash IS the
  attributes), so there's nothing to update.
#}
{%- set obs = ref('int_posting_observations') -%}
{%- set start = none -%}
{%- if is_incremental() -%}
    {%- set start = incremental_start(
        "select min(o.dt) from " ~ obs ~ " o anti join " ~ this ~ " a using (posting_key, attributes_hash)") -%}
    {%- if start is none -%}{%- set start = '9999-12-31' -%}{%- endif -%}  {#- nothing new: read no files -#}
{%- endif -%}

{%- set new_versions_sql -%}
    -- first day each new (posting, hash) pair was seen
    select o.posting_key, o.attributes_hash, min(o.dt) as first_seen_dt
    from {{ obs }} as o
    {% if is_incremental() -%}
    anti join {{ this }} as a using (posting_key, attributes_hash)
    {%- endif %}
    where true {{ dt_window('o.dt', start_dt=start) }}
    group by all
{%- endset -%}

{#- Only the days on which a new version first appeared need parsing. Listing
    them as literals lets DuckDB skip every other dt= folder (ADR-041). -#}
{%- set days = [] -%}
{%- if execute -%}
    {%- for row in run_query("select distinct first_seen_dt from (" ~ new_versions_sql ~ ") order by 1") -%}
        {%- do days.append(row[0].isoformat()) -%}
    {%- endfor -%}
{%- endif %}

with new_versions as (
    {{ new_versions_sql }}
)

-- Join FIRST, hash after: the wide columns (descriptions) of rows that aren't
-- a new version's first day are dropped while streaming, instead of being
-- held in memory for a join (that ran out of memory on a 30-day batch).
select
    p.posting_key,
    n.attributes_hash,
    n.first_seen_dt,
    {% for c in tracked_columns() %}p.{{ c }},
    {% endfor -%}
    p.published_at,
    p.posting_url
from {{ ref('int_postings__daily') }} as p
join new_versions as n
  on p.posting_key = n.posting_key
 and p.dt = n.first_seen_dt
where {% if days %}p.dt in ({% for d in days %}date '{{ d }}'{{ ", " if not loop.last }}{% endfor %}){% else %}false{% endif %}
  and {{ attributes_hash(prefix='p.') }} = n.attributes_hash
