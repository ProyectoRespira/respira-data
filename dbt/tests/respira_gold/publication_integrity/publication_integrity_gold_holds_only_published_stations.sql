-- respira_gold holds no station the run's routing snapshot does not publish,
-- and no row dated before its station's publish_from (DATA 08).
--
-- Checked against respira_control.station_routing directly, independently of
-- int_published_stations (see macros/publication_integrity.sql). Rows report
-- the relation and the stable station id, never a station code.
--
-- Severity follows the routing mode:
--
-- * enforce: error. Gold must hold only published stations, and the
--   publication integrity gate (pipelines/tasks/publication_integrity.py)
--   turns this test's failure into a failed run.
-- * report: warn. Gold still publishes every station by design, so failing
--   would alert on every run until enforce is switched on. As a warning it
--   still runs against real data before enforce (a broken test surfaces now,
--   not on the first enforce run), and its row count is what enforce would
--   remove. dbt counts a warning as passed, so it never alerts.
--
-- Without a routing_run_id (a manual `dbt test`) there is nothing to compare
-- against: report mode returns nothing, enforce fails.

{%- set mode = publication_integrity_mode() | trim -%}
{%- set run_id = publication_integrity_run_id() | trim -%}
{{ config(severity=('error' if mode == 'enforce' else 'warn')) }}

{% if not run_id %}
select
  'routing_run_id missing' as problem,
  null::text as relation,
  null::bigint as station_id
where {{ 'true' if mode == 'enforce' else 'false' }}
{% else %}
with published as (
  {{ publication_integrity_published_stations(run_id) }}
),

gold_station_rows as (
  select 'stations' as relation, id as station_id, null::timestamptz as earliest
  from {{ ref('stations') }}

  union all

  select 'station_readings_gold', station_id, min(date_localtime)
  from {{ ref('station_readings_gold') }}
  group by station_id

  union all

  select 'station_inference_features', station_id, min(date_utc)
  from {{ ref('station_inference_features') }}
  group by station_id
)

select 'routing snapshot missing' as problem, null::text as relation, null::bigint as station_id
where not exists (
  select 1
  from respira_control.station_routing_run
  where run_id = '{{ run_id }}'
)

union all

select 'not published', g.relation, g.station_id
from gold_station_rows g
left join published p
  on p.station_id = g.station_id
where p.station_id is null

union all

select 'before publish_from', g.relation, g.station_id
from gold_station_rows g
join published p
  on p.station_id = g.station_id
where g.earliest < p.publish_from
{% endif %}
