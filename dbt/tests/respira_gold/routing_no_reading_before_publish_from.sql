-- ROUTING_MODE=enforce (DATA 06): no public reading or ML feature of a
-- published station is dated before its publish_from.
--
-- Rows written before the station was published (or before its publish_from
-- was moved later) stay in the incremental tables until the reconciliation
-- step (DATA 07) deletes them; until then this test fails.
--
-- Report mode publishes every station's full history, as before routing.

{% if gold_routing_enforced() %}
with published as (
  select project_station_id, publish_from
  from {{ ref('int_published_stations') }}
),

early_rows as (
  select 'station_readings_gold' as relation, r.station_id, min(r.date_localtime) as earliest
  from {{ ref('station_readings_gold') }} r
  join published p
    on p.project_station_id = r.station_id
  where r.date_localtime < p.publish_from
  group by r.station_id

  union all

  select 'station_inference_features', f.station_id, min(f.date_utc)
  from {{ ref('station_inference_features') }} f
  join published p
    on p.project_station_id = f.station_id
  where f.date_utc < p.publish_from
  group by f.station_id
)

select relation, station_id, earliest
from early_rows
{% else %}
select null::text as relation, null::bigint as station_id, null::timestamptz as earliest
where false
{% endif %}
