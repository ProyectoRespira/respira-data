{#-
  Bounded incremental runs of station_readings_gold.

  The hourly chain station_readings_gold reads (int_measurements_hourly ->
  int_station_hourly_wide -> int_station_hourly_filled -> ..._calibrated ->
  ..._aqi) is made of views over the whole measurement history. The fill step
  builds a per-station hourly spine and carries values across gaps with window
  functions, so PostgreSQL cannot push the incremental date filter down to the
  measurements scan: every hourly run used to recompute all of history.

  On incremental runs station_readings_gold renders the same chain inline,
  starting at a lower bound `since` instead of the beginning of time (each
  macro of the chain takes an optional `since`; without it they render the
  views exactly as before). Two things keep the rows it writes identical to a
  full computation:

  * Rolling windows. station_readings_gold writes hours from `start` (the
    newest stored hour minus two days, as before). Its 24-hour statistics at
    hour t read aqi_pm2_5 over [t-23h, t], and each aqi_pm2_5 is the mean of
    the 24 filled hourly rows [u-23h, u] (int_station_hourly_aqi). The oldest
    filled hour any written row depends on is therefore start-46h; `since` is
    start-48h, truncated to the hour.

  * Gap filling. int_station_hourly_filled interpolates (or carries forward)
    between the previous and next observation of each variable, however far
    apart they are. The next one is always inside the bounded scan; the
    previous one may be months older. So besides every measurement from
    `since` on, the scan keeps each stream's last hour before `since`: the
    fill sees the same previous observation, and the spine still starts at
    `since` for any station that has older data. Those few hours before
    `since` can only enter the 24-row AQI windows of hours before since+23h,
    which no written row reads; station_readings_gold drops them before its
    own windows.

  Full builds, and every other model reading these views, are unchanged.
-#}

{#-
  The bounds of an incremental run, as SQL timestamptz literals, read once so
  the planner sees constants (an index range scan on the measurements) rather
  than a subquery it has to guess about.
-#}
{% macro project_serving_incremental_window(rebuild_stations=[]) -%}
  {%- if not execute -%}
    {{- return({'start': "'1970-01-01'::timestamptz", 'since': "'1970-01-01'::timestamptz"}) -}}
  {%- endif -%}
  {%- set query -%}
    with lookback as (
      select coalesce(max(date_localtime), '1970-01-01'::timestamptz) - interval '2 days' as start
      from {{ this }}
    )
    select
      start::text as start,
      (
        date_trunc('hour', least(
          start
          {%- if rebuild_stations %},
          (select min(rebuild_from) from {{ gold_rebuild_station_values(rebuild_stations) }} as w(station_id, rebuild_from))
          {%- endif %}
        )) - interval '48 hours'
      )::text as since
    from lookback
  {%- endset -%}
  {%- set row = run_query(query).rows[0] -%}
  {{- return({
    'start': "'" ~ row[0] ~ "'::timestamptz",
    'since': "'" ~ row[1] ~ "'::timestamptz"
  }) -}}
{%- endmacro %}


{#-
  The relation a chain macro reads: the project's view, or, on a bounded run,
  the upstream macro rendered inline with the same `since`.
-#}
{% macro project_serving_upstream(project_code, model_name, since=none) -%}
  {%- if since is none -%}
    {{- return(project_ref(project_code, model_name)) -}}
  {%- elif model_name == 'int_station_hourly_aqi' -%}
    {%- set sql = project_serving_int_station_hourly_aqi(project_code, since=since) -%}
  {%- elif model_name == 'int_station_hourly_calibrated' -%}
    {%- set sql = project_serving_int_station_hourly_calibrated(project_code, since=since) -%}
  {%- elif model_name == 'int_station_hourly_filled' -%}
    {%- set sql = project_serving_int_station_hourly_filled(project_code, since=since) -%}
  {%- elif model_name == 'int_station_hourly_wide' -%}
    {%- set sql = project_serving_int_station_hourly_wide(project_code, since=since) -%}
  {%- elif model_name == 'int_measurements_hourly' -%}
    {#- As models/projects/respira_gold/gold/int_measurements_hourly.sql. -#}
    {%- set sql = project_serving_int_measurements_hourly(
      project_code,
      published_only=(project_code == 'respira_gold' and gold_routing_enforced()),
      since=since
    ) -%}
  {%- else -%}
    {{- exceptions.raise_compiler_error("project_serving_upstream: no bounded form of " ~ model_name) -}}
  {%- endif -%}
  {{- return('(\n' ~ sql ~ '\n)') -}}
{%- endmacro %}


{#-
  fct_measurements_silver, or on a bounded run: every measurement from `since`
  on, plus each stream's last hour before it. Both lookups use the
  (stream_id, timestamp) index.
-#}
{% macro project_serving_measurements_since(since=none) -%}
  {%- if since is none -%}
    {{- return(ref('fct_measurements_silver')) -}}
  {%- endif -%}
  {%- set sql -%}
(
  select recent.*
  from {{ ref('fct_measurements_silver') }} recent
  where recent.timestamp >= {{ since }}

  union all

  select previous.*
  from {{ ref('dim_streams') }} streams
  cross join lateral (
    select max(m.timestamp) as last_timestamp
    from {{ ref('fct_measurements_silver') }} m
    where m.stream_id = streams.id
      and m.timestamp < {{ since }}
  ) last_before
  cross join lateral (
    select m.*
    from {{ ref('fct_measurements_silver') }} m
    where m.stream_id = streams.id
      and m.timestamp >= date_trunc('hour', last_before.last_timestamp)
      and m.timestamp < {{ since }}
    -- Keeps the planner from flattening this into a hash join over the whole
    -- table: each stream's hour stays an index range scan.
    offset 0
  ) previous
)
  {%- endset -%}
  {{- return(sql) -}}
{%- endmacro %}
