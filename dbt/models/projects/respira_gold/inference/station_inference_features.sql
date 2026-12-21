{{ config(
  materialized='incremental',
  unique_key=['station_id', 'date_utc'],
  incremental_strategy='merge',
  indexes=[
    {'columns': ['station_id', 'date_utc'], 'unique': true}
  ]
) }}

{#- Targeted rebuild windows (DATA 07, gold_rebuild.sql). -#}
{%- set rebuild = gold_rebuild_windows() %}

with station_base as (
  select
    sr.*,
    st.region_id
  from {{ ref('station_readings_gold') }} sr
  join {{ ref('stations') }} st
    on st.id = sr.station_id

  {% if is_incremental() %}
  where sr.date_localtime >= (
    select coalesce(max(date_utc), '1970-01-01'::timestamptz) from {{ this }}
  ) - interval '2 days'
  {%- if rebuild.stations %}
     or exists (
       select 1
       from {{ gold_rebuild_station_values(rebuild.stations) }} as w(station_id, rebuild_from)
       where w.station_id = sr.station_id
         and sr.date_localtime >= w.rebuild_from
     )
  {%- endif %}
  {%- if rebuild.regions %}
     -- Every station of a rebuilt region: their rows embed its aggregates.
     or exists (
       select 1
       from {{ gold_rebuild_region_values(rebuild.regions) }} as w(region_id, rebuild_from, rebuild_to)
       where w.region_id = st.region_id
         and sr.date_localtime between w.rebuild_from and w.rebuild_to
     )
  {%- endif %}
  {% endif %}
),

region_features as (
  select * from {{ ref('region_readings_gold') }}
),

weather_features as (
  select * from {{ ref('region_weather_hourly') }}
)

select
  sb.station_id,
  sb.date_localtime as date_utc,

  sb.pm1,
  sb.pm2_5,
  sb.pm10,
  sb.pm2_5_avg_6h,
  sb.pm2_5_max_6h,
  sb.pm2_5_skew_6h,
  sb.pm2_5_std_6h,

  sb.aqi_pm2_5,
  sb.aqi_pm10,
  sb.aqi_level,
  sb.aqi_pm2_5_max_24h,
  sb.aqi_pm2_5_skew_24h,
  sb.aqi_pm2_5_std_24h,

  rf.pm2_5_region_avg,
  rf.pm2_5_region_max,
  rf.pm2_5_region_skew,
  rf.pm2_5_region_std,
  rf.aqi_region_avg,
  rf.aqi_region_max,
  rf.aqi_region_skew,
  rf.aqi_region_std,
  rf.level_region_max,

  wf.temperature_c as temperature,
  wf.humidity,
  wf.pressure,
  wf.wind_speed,
  wf.wind_dir_sin,
  wf.wind_dir_cos

from station_base sb
left join region_features rf
  on rf.region_id = sb.region_id
 and rf.date_utc = sb.date_localtime
left join weather_features wf
  on wf.region_id = sb.region_id
 and wf.date_localtime = sb.date_localtime
