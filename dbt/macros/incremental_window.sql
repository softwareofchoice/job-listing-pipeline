{#
  Which raw days an incremental model should (re)load (ADR-041).

  Returned as a SQL condition with LITERAL dates, worked out at compile time
  with run_query. A literal matters: DuckDB then prunes the dt= folders before
  opening any file (measured: 2 days out of 180 read in 3.5 s). A subquery
  like `dt > (select max(dt) from this)` is only known while the query runs,
  and may scan every file first.

    load_from / load_until vars   explicit window, used by `jobpipe.rebuild`
                                  to replay history in batches
    otherwise, incremental run    from (latest loaded day - lookback); the
                                  lookback reloads recent days so a same-day
                                  re-run of ingest replaces that day's rows
    otherwise, first build        everything
#}
{% macro dt_window(column='dt', start_dt=none) -%}
    {%- set load_from = var('load_from', none) or start_dt -%}
    {%- set load_until = var('load_until', none) -%}
    {%- if load_from %} and {{ column }} >= date '{{ load_from }}'{% endif -%}
    {%- if load_until %} and {{ column }} <= date '{{ load_until }}'{% endif -%}
{%- endmacro %}


{% macro incremental_start(sql) -%}
    {#- First column of the first row of `sql`, as an ISO date string, or none.
        Only meaningful at execution time (dbt's parse phase has no results). -#}
    {%- if execute -%}
        {%- set result = run_query(sql) -%}
        {%- set value = result.columns[0].values()[0] if result.rows | length > 0 else none -%}
        {{- return(value.isoformat() if value else none) -}}
    {%- endif -%}
    {{- return(none) -}}
{%- endmacro %}


{# The columns that define a "change" in SCD2 (ADR-013), hashed into one value.
   One definition, used by both incremental models. #}
{% macro tracked_columns() -%}
    {{ return(['title', 'department', 'team', 'location_raw', 'locations_raw',
               'workplace_type', 'employment_type', 'description_text',
               'pay_min', 'pay_max', 'pay_currency', 'pay_period']) }}  {#- pay: ADR-042 -#}
{%- endmacro %}

{% macro attributes_hash(prefix='') -%}
md5(concat_ws('|' {%- for c in tracked_columns() %}, coalesce({{ prefix }}{{ c }}::varchar, '∅'){% endfor %}))
{%- endmacro %}
