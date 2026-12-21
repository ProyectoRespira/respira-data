{#-
  published_only (respira_gold with ROUTING_MODE=enforce, see gold_routing.sql):
  air-quality measurements are kept only for stations in int_published_stations
  and only from the first hour that starts at or after their publish_from, so
  nothing measured before publish_from reaches gold, not even through the
  24-hour AQI and rolling windows computed further down. Weather stations
  (Meteostat) are not routed and pass unchanged: they are not in the station
  catalog and carry nobody's private data.
-#}
{% macro project_serving_int_measurements_hourly(project_code, published_only=false, since=none) -%}
with base as (
  select
    m.timestamp,
    date_trunc('hour', m.timestamp) as date_hour,
    m.value_parsed,
    project_streams.station_id,
    st.code as station_code,
    dv.code as variable_code,
    ds.name as data_source_name
  from {{ project_serving_measurements_since(since) }} m
  join {{ project_ref(project_code, 'int_project_streams') }} project_streams
    on project_streams.id = m.stream_id
  join {{ ref('dim_stations') }} st
    on st.id = project_streams.station_id
  join {{ ref('dim_variables') }} dv
    on dv.id = project_streams.variable_id
  join {{ ref('dim_data_sources') }} ds
    on ds.id = project_streams.data_source_id
  {%- if published_only %}
  left join {{ ref('int_published_stations') }} published
    on published.core_station_id = project_streams.station_id
  {%- endif %}
  where dv.code in (
    'pm1',
    'pm25',
    'pm10',
    'temperature_c',
    'hum',
    'pres',
    'wspd',
    'wdir'
  )
  {%- if published_only %}
    and (
      coalesce(st.properties->>'source', '') = 'Meteostat'
      or date_trunc('hour', m.timestamp) >= published.publish_from
    )
  {%- endif %}
)

select
  station_id,
  station_code,
  variable_code,
  data_source_name,
  date_hour,
  avg(value_parsed) as value_hourly
from base
group by 1,2,3,4,5
{%- endmacro %}
