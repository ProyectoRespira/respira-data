{#-
  published_only (respira_gold with ROUTING_MODE=enforce): only the stations
  in int_published_stations, i.e. public in the run's routing snapshot with a
  publish_from already reached. A private or unpolicied station is not in the
  table at all.
-#}
{% macro project_serving_stations(project_code, published_only=false) -%}
with stations as (
  select * from {{ project_ref(project_code, 'int_air_quality_stations') }}
  {%- if published_only %}
  where id in (
    select core_station_id from {{ ref('int_published_stations') }}
  )
  {%- endif %}
),

station_id_map as (
  select * from {{ ref('int_station_id_map') }}
),

station_map as (
  select * from {{ project_ref(project_code, 'int_station_regions') }}
),

latest_station_readings as (
  select
    station_id,
    max(date_localtime) as latest_reading_at
  from {{ project_ref(project_code, 'station_readings_gold') }}
  group by 1
),

regions as (
  select id, region_code from {{ project_ref(project_code, 'regions') }}
)

select
  -- Stable: assigned once per station_code in respira_control.station_id_registry
  -- and never reused (see int_station_id_map).
  sm.project_station_id as id,
  -- The pipeline's natural key, exposed to the backend so the Backoffice can
  -- address a station in `station_overrides` and the respira_control tables.
  s.code as station_code,
  {{ station_display_name('s.properties', 's.name') }} as name,
  s.latitude,
  s.longitude,
  r.id as region_id,
  (
    s.status = 'active'
    and coalesce(lr.latest_reading_at >= now()::timestamptz - interval '7 days', false)
  ) as is_station_on,
  coalesce(s.is_pattern_station, false) as is_pattern_station
from stations s
join station_id_map sm
  on sm.core_station_id = s.id
left join station_map m
  on m.station_code = s.code
left join latest_station_readings lr
  on lr.station_id = sm.project_station_id
left join regions r
  on r.region_code = m.region_code
{%- endmacro %}
