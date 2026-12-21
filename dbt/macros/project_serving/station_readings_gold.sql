{#-
  only_active_stations: gold publishes readings only for stations whose status
  is 'active', which includes the backoffice hold (is_station_on=inactive).
  respira_private passes false: a publication hold must not erase institutional
  history, and with the incremental lookback an hour skipped while a station is
  held would never be filled in afterwards.

  published_only (respira_gold with ROUTING_MODE=enforce): only stations in
  int_published_stations, and only hours from their publish_from on. The
  hourly chain upstream already drops what was measured before publish_from;
  this is the same rule applied where the rows are written. Rows already in the
  incremental table are not deleted here: that is the reconciliation step's
  job (DATA 07).

  rebuild_stations ([[station_id, from], ...], gold_rebuild.sql): besides the
  usual two-day lookback, recompute these stations from `from` on. The
  reconciliation step uses it to backfill a station that became public.

  Incremental runs write the hours from `start` (newest stored hour minus two
  days, plus each rebuild station from its `from`) and read the hourly chain
  from `since`, 48 hours before the oldest of those, so the 6h and 24h windows
  below see the same rows a full build would. See bounded_lookback.sql.
-#}
{% macro project_serving_station_readings_gold(project_code, only_active_stations=true, published_only=false, rebuild_stations=[]) -%}
{%- set window = project_serving_incremental_window(rebuild_stations) if is_incremental() else none -%}
{%- if not execute -%}
  {#- Render the bounded chain at parse time too, so dbt records its refs. -#}
  {%- do project_serving_upstream(project_code, 'int_station_hourly_aqi', "null::timestamptz") -%}
{%- endif -%}
with active_air_quality_stations as (
  select id as core_station_id
  from {{ project_ref(project_code, 'int_air_quality_stations') }}
  {%- if only_active_stations %}
  where status = 'active'
  {%- endif %}
),

base as (
  select
    m.project_station_id as station_id,
    a.date_localtime,
    a.pm_calibrated,
    a.pm2_5,
    case
      -- MADES stations do not provide pm1, so approximate it from pm2_5 for downstream features.
      when a.pm1 is null and a.pm2_5 is not null then 0.85 * a.pm2_5
      else a.pm1
    end as pm1,
    a.pm10,
    a.aqi_pm2_5,
    a.aqi_pm10,
    a.aqi_level
  from {{ project_serving_upstream(project_code, 'int_station_hourly_aqi', window.since if window else none) }} a
  join active_air_quality_stations active_stations
    on active_stations.core_station_id = a.station_id
  join {{ ref('int_station_id_map') }} m
    on m.core_station_id = a.station_id
  {%- if published_only %}
  join {{ ref('int_published_stations') }} published
    on published.core_station_id = a.station_id
   and a.date_localtime >= published.publish_from
  {%- endif %}

  {% if window %}
  where a.date_localtime >= {{ window.since }}
  {% endif %}
),

stats as (
  select
    base.*,

    avg(pm2_5) over w6 as pm2_5_avg_6h,
    max(pm2_5) over w6 as pm2_5_max_6h,
    stddev_pop(pm2_5) over w6 as pm2_5_std_6h,
    (
      avg(power(pm2_5, 3)) over w6
      - 3 * avg(pm2_5) over w6 * avg(power(pm2_5, 2)) over w6
      + 2 * power(avg(pm2_5) over w6, 3)
    ) / nullif(power(stddev_pop(pm2_5) over w6, 3), 0) as pm2_5_skew_6h,

    max(aqi_pm2_5) over w24 as aqi_pm2_5_max_24h,
    stddev_pop(aqi_pm2_5) over w24 as aqi_pm2_5_std_24h,
    (
      avg(power(aqi_pm2_5, 3)) over w24
      - 3 * avg(aqi_pm2_5) over w24 * avg(power(aqi_pm2_5, 2)) over w24
      + 2 * power(avg(aqi_pm2_5) over w24, 3)
    ) / nullif(power(stddev_pop(aqi_pm2_5) over w24, 3), 0) as aqi_pm2_5_skew_24h

  from base
  window
    w6 as (
      partition by station_id
      order by date_localtime
      range between interval '5 hours' preceding and current row
    ),
    w24 as (
      partition by station_id
      order by date_localtime
      range between interval '23 hours' preceding and current row
    )
)

select
  {{ surrogate_key_bigint(["station_id", "date_localtime"]) }} as id,
  station_id,
  null::bigint as airnow_id,
  date_localtime,
  pm_calibrated,
  pm1,
  pm2_5,
  pm10,
  pm2_5_avg_6h,
  pm2_5_max_6h,
  coalesce(pm2_5_skew_6h, 0.0) as pm2_5_skew_6h,
  pm2_5_std_6h,
  aqi_pm2_5,
  aqi_pm10,
  aqi_level,
  aqi_pm2_5_max_24h,
  coalesce(aqi_pm2_5_skew_24h, 0.0) as aqi_pm2_5_skew_24h,
  aqi_pm2_5_std_24h
from stats
{%- if window %}
where date_localtime >= {{ window.start }}
  {%- if rebuild_stations %}
   or exists (
     select 1
     from {{ gold_rebuild_station_values(rebuild_stations) }} as w(station_id, rebuild_from)
     where w.station_id = stats.station_id
       and stats.date_localtime >= w.rebuild_from
   )
  {%- endif %}
{%- endif %}
{%- endmacro %}
