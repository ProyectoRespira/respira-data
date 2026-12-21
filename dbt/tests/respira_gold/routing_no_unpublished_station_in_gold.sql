-- ROUTING_MODE=enforce (DATA 06): respira_gold holds no station that is not
-- published in the run's routing snapshot: no private station, none without a
-- policy, none whose publish_from is still in the future.
--
-- Covers the stations table and the incremental tables keyed by station. Those
-- keep rows written by earlier runs, so after a station is made private this
-- test fails until the reconciliation step (DATA 07) has deleted them.
--
-- Report mode publishes every station, as before routing; nothing to check.
-- Rows report ids only, never station codes.

{% if gold_routing_enforced() %}
with published as (
  select project_station_id
  from {{ ref('int_published_stations') }}
),

gold_station_ids as (
  select 'stations' as relation, id as station_id
  from {{ ref('stations') }}

  union all

  select distinct 'station_readings_gold', station_id
  from {{ ref('station_readings_gold') }}

  union all

  select distinct 'station_inference_features', station_id
  from {{ ref('station_inference_features') }}
)

select g.relation, g.station_id
from gold_station_ids g
where not exists (
  select 1
  from published p
  where p.project_station_id = g.station_id
)
{% else %}
select null::text as relation, null::bigint as station_id
where false
{% endif %}
