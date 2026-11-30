{#
  A short, human pay label for the list (ADR-042):
    $150K–$190K   £60K–£70K   CA$95K   $62.98–$110.58/hr   $12.5K/mo
  Display only. pay_source says whether it came from a structured field or
  the description text.
#}
{% macro pay_amount(x, period) -%}
    case
        when {{ x }} is null then null
        when {{ period }} = 'hour' or {{ x }} < 1000 then printf('%.2f', {{ x }})
        else regexp_replace(printf('%.1f', {{ x }} / 1000), '\.0$', '') || 'K'
    end
{%- endmacro %}

{% macro pay_symbol(currency) -%}
    case upper(coalesce({{ currency }}, 'USD'))
        when 'USD' then '$' when 'GBP' then '£' when 'EUR' then '€'
        when 'CAD' then 'CA$' when 'AUD' then 'A$' when 'SGD' then 'S$' when 'NZD' then 'NZ$'
        else upper({{ currency }}) || ' '
    end
{%- endmacro %}

{% macro pay_label(lo, hi, currency, period) -%}
    case when coalesce({{ hi }}, {{ lo }}) is not null then
        case
            when {{ lo }} is null or {{ hi }} is null or {{ lo }} = {{ hi }}
                then {{ pay_symbol(currency) }} || {{ pay_amount('coalesce(' ~ hi ~ ', ' ~ lo ~ ')', period) }}
            else {{ pay_symbol(currency) }} || {{ pay_amount(lo, period) }}
                 || '–' || {{ pay_symbol(currency) }} || {{ pay_amount(hi, period) }}
        end
        || case {{ period }}
            when 'year' then '' when 'month' then '/mo' when 'week' then '/wk'
            when 'biweek' then '/2wk' when 'day' then '/day' when 'hour' then '/hr'
            else coalesce('/' || {{ period }}, '')
        end
    end
{%- endmacro %}

{# "150,000" / "150,000.00" -> 150000; "150K" / "150.5k" -> 150000 / 150500 #}
{% macro pay_to_number(expr) -%}
    case when lower({{ expr }}) like '%k'
         then trim(regexp_replace({{ expr }}, '[kK]', ''))::double * 1000
         else replace({{ expr }}, ',', '')::double
    end
{%- endmacro %}
