{% macro project_serving_int_air_quality_stations(project_code) -%}
select
  id,
  code,
  name,
  latitude,
  longitude,
  status,
  properties,
  is_pattern_station
from {{ project_ref(project_code, 'int_project_stations') }}
where coalesce(properties->>'source', '') <> 'Meteostat'
{%- endmacro %}
