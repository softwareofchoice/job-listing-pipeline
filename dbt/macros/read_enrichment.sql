{#
  Table function over the enrichment layer (ADR-044), like read_raw over the
  job boards. Unlike the job boards, it's normal for there to be NO files yet
  (fresh setup, or no Diffbot token), and DuckDB fails on a glob with no
  matches. So it checks at compile time and returns an empty relation with
  the same columns instead.
#}
{% macro read_enrichment(file_name, source_name='diffbot') %}
{%- set pattern = var("enrichment_root") ~ "/source=" ~ source_name ~ "/dt=*/company=*/" ~ file_name -%}
{%- set n = 0 -%}
{%- if execute -%}
    {%- set n = run_query("select count(*) from glob('" ~ pattern ~ "')").columns[0].values()[0] -%}
{%- endif -%}
{%- if n > 0 -%}
read_json_objects('{{ pattern }}', format = 'auto', hive_partitioning = true,
                  maximum_object_size = {{ var("max_json_bytes") }})
{%- else -%}
(select null::varchar as source, null::date as dt, null::varchar as company, null::json as json where false)
{%- endif -%}
{% endmacro %}
