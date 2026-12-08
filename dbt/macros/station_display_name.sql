{#-
  Display name of an air-quality station as the backend shows it: the canonical
  name prefixed with its source. Shared by gold `stations` and
  `int_station_catalog` so the catalog the webapp reads from respira_control
  names a station exactly as the public API does. Moved here verbatim from
  stations.sql; change it in one place only.

  The regex literal has a single backslash: with standard_conforming_strings on,
  '\\s' would be a literal backslash followed by "s", and a name that already
  starts with "Respira:" came out as "Respira: Respira: ...".
-#}
{% macro station_display_name(properties_col, name_col) -%}
  case
    when lower(coalesce({{ properties_col }}->>'source', '')) = 'fiuna' then 'FIUNA: ' || {{ name_col }}
    when lower(coalesce({{ properties_col }}->>'source', '')) = 'airelibre' then 'AireLibre: ' || {{ name_col }}
    when lower(coalesce({{ properties_col }}->>'source', '')) = 'mades open' then 'MADES: ' || {{ name_col }}
    when lower(coalesce({{ properties_col }}->>'source', '')) = 'respira' then
      'Respira: ' || regexp_replace({{ name_col }}, '^Respira:\s*', '', 'i')
    else {{ name_col }}
  end
{%- endmacro %}
