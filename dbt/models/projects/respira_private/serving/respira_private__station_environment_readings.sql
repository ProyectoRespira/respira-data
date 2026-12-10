{#-
  Hourly environmental readings for the institutional panel and app: CO2, VOC
  index, NOx index, temperature and humidity (relation
  respira_private.station_environment_readings).

  Private only. These metrics are served to institutions and never published,
  so this model has no respira_gold counterpart and, unlike the other models
  here, is not a macro in macros/project_serving/: there is nothing for gold to
  share. It also reads canonical silver directly instead of going through
  int_measurements_hourly / int_station_hourly_wide. Those feed
  int_station_hourly_filled, whose hourly grid spans every hour any of their
  variables has data; adding these variables there would let PM be
  interpolated into hours that only have CO2, i.e. invent station_readings_gold
  rows and ML features.

  Grain: one row per (station_id, date_localtime) with at least one sample of
  the five variables. Nothing is filled: an hour without samples has no row,
  and a variable without samples in an hour is null. CO2 and the two indices
  are not forward-filled in silver either (variable_rules.allow_null=false).

  date_localtime is built exactly like station_readings_gold's (the hour of
  the silver timestamp, as timestamptz), so the backend can join both tables
  on (station_id, date_localtime). station_id is the shared id from
  int_station_id_map, as in respira_private.stations.
-#}
{{ config(
  materialized='incremental',
  unique_key=['station_id','date_localtime'],
  incremental_strategy='merge',
  indexes=[
    {'columns': ['station_id', 'date_localtime'], 'unique': true}
  ]
) }}

with environment_streams as (
  select
    ps.id as stream_id,
    ps.station_id as core_station_id,
    ps.data_source_id,
    dv.code as variable_code
  from {{ ref('respira_private__int_project_streams') }} ps
  join {{ ref('dim_variables') }} dv
    on dv.id = ps.variable_id
  -- Air-quality stations only (Meteostat weather stations are not in
  -- respira_private.stations). No status filter: like this project's
  -- station_readings_gold, a paused station keeps its history.
  join {{ ref('respira_private__int_air_quality_stations') }} aq
    on aq.id = ps.station_id
  -- AirGradient sensors only (the Respira network, source respira_airbyte):
  -- the product scopes these metrics to them, and FIUNA/MADES stations, which
  -- do report temperature and humidity, are out of scope.
  join {{ ref('dim_data_sources') }} ds
    on ds.id = ps.data_source_id
  where dv.code in ('co2', 'tvoc_index', 'nox_index', 'temperature_c', 'hum')
    and ds.name = 'respira_airbyte'
),

-- Hourly mean per stream (station, source, variable), as int_measurements_hourly
-- does for PM: every sample in the hour weighs the same, and there is no
-- minimum sample count, so an hour that shows PM can show these too.
source_hourly as (
  select
    s.core_station_id,
    s.data_source_id,
    s.variable_code,
    date_trunc('hour', m.timestamp) as date_localtime,
    avg(m.value_parsed) as value_hourly
  from {{ ref('fct_measurements_silver') }} m
  join environment_streams s
    on s.stream_id = m.stream_id
  {% if is_incremental() %}
  -- Same 2-day lookback as station_readings_gold, filtered on silver so the
  -- timestamp index applies. The cutoff falls on an hour boundary, so every
  -- hour that is recomputed is recomputed from all of its samples.
  where m.timestamp >= (
    select coalesce(max(date_localtime), '1970-01-01'::timestamptz) from {{ this }}
  ) - interval '2 days'
  {% endif %}
  group by 1, 2, 3, 4
),

station_hourly as (
  -- Several sources for one station and variable are averaged, as
  -- int_station_hourly_wide does.
  select
    core_station_id,
    date_localtime,
    avg(case when variable_code = 'co2' then value_hourly end) as co2,
    avg(case when variable_code = 'tvoc_index' then value_hourly end) as voc_index,
    avg(case when variable_code = 'nox_index' then value_hourly end) as nox_index,
    avg(case when variable_code = 'temperature_c' then value_hourly end) as temperature_c,
    avg(case when variable_code = 'hum' then value_hourly end) as humidity
  from source_hourly
  group by 1, 2
)

select
  {{ surrogate_key_bigint(["id_map.project_station_id", "h.date_localtime"]) }} as id,
  id_map.project_station_id as station_id,
  h.date_localtime,
  h.co2,
  h.voc_index,
  h.nox_index,
  h.temperature_c,
  h.humidity
from station_hourly h
join {{ ref('int_station_id_map') }} id_map
  on id_map.core_station_id = h.core_station_id
