{#-
  published_only (respira_gold with ROUTING_MODE=enforce): has_pattern_data
  only counts published stations, so a private reference station does not
  show through the public regions table.
-#}
{% macro project_serving_regions(project_code, published_only=false) -%}
with regions as (
  select * from {{ project_ref(project_code, 'int_regions') }}
),

station_map as (
  select * from {{ project_ref(project_code, 'int_station_regions') }}
),

weather_map as (
  select * from {{ project_ref(project_code, 'int_region_weather_stations') }}
),

station_flags as (
  select
    m.region_code,
    bool_or(s.is_pattern_station) as has_pattern_data
  from station_map m
  join {{ project_ref(project_code, 'int_air_quality_stations') }} s
    on s.code = m.station_code
  {%- if published_only %}
  join {{ ref('int_published_stations') }} published
    on published.core_station_id = s.id
  {%- endif %}
  group by 1
),

weather_flags as (
  select
    m.region_code,
    count(*) > 0 as has_weather_data
  from weather_map m
  group by 1
)

select
  {{ surrogate_key_bigint(["r.region_code"]) }} as id,
  r.name,
  r.region_code,
  r.bbox,
  coalesce(w.has_weather_data, false) as has_weather_data,
  coalesce(p.has_pattern_data, false) as has_pattern_data
from regions r
left join weather_flags w
  on w.region_code = r.region_code
left join station_flags p
  on p.region_code = r.region_code
{%- endmacro %}
