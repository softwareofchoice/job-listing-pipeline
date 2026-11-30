{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='dt',
    on_schema_change='fail',
) }}
{#
  One NARROW row per posting per successful fetch day (ADR-041): which
  postings were open on which day, and a hash of their tracked attributes.
  The input for SCD2.

  Incremental: each build parses only the newest raw days instead of every
  raw file. delete+insert on dt replaces every reloaded DAY completely, so a
  posting that disappeared in a same-day re-run disappears here too.

  Why dt and not (source, company_slug, dt): a raw partition is only written
  on a successful fetch and never deleted, so reloading a day always brings
  back every board-day it had. And a single key makes dbt-duckdb generate
  `delete ... where dt in (select dt from <new rows>)`, which only hashes the
  small new batch. The three-column key generates `delete ... using <new rows>
  where ...`, whose memory grew with the table until a rebuild ran out of it
  after ~105 days.

  The full attributes (title, description, ...) are NOT kept per day: a long
  description repeated every day is what made full rebuilds run out of
  memory. They're stored once per version in int_posting_attributes.
#}
{%- set start = none -%}
{%- if is_incremental() -%}
    {%- set start = incremental_start(
        "select max(dt) - interval " ~ var('incremental_lookback_days') ~ " day from " ~ this) -%}
{%- endif %}

select
    posting_key,
    source,
    company_slug,
    posting_id,
    dt,
    {{ attributes_hash() }} as attributes_hash
from {{ ref('int_postings__daily') }}
where true {{ dt_window(start_dt=start) }}
