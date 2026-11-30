{# Company name with case and punctuation removed: "Gen Digital" = "gen-digital". #}
{% macro norm_name(x) %}lower(regexp_replace({{ x }}, '[^a-zA-Z0-9]', '', 'g')){% endmacro %}

{# Host part of a URL, lower-cased, without www.: "https://www.Discord.com/x" -> "discord.com" #}
{% macro norm_host(x) %}regexp_replace(lower(regexp_replace(coalesce({{ x }}, ''), '^https?://', '')), '^www\.|/.*$', '', 'g'){% endmacro %}
