{{ config(
  materialized='view',
  pre_hook="{{ assert_gold_routing_snapshot() }}"
) }}

-- Air-quality stations respira_gold may publish in this run, and from when.
--
-- A station is published when its decision in the run's routing snapshot
-- (respira_control.station_routing, var routing_run_id) is public and its
-- publish_from is not later than the moment the snapshot was taken. A station
-- that is private, has no policy (private by default), or is missing from the
-- snapshot is not here. The snapshot time, not now(), is the cut-off, so a
-- Prefect retry that reuses the snapshot routes exactly like the first attempt.
--
-- With ROUTING_MODE=enforce, stations, station_readings_gold (and the hourly
-- chain under it), regions, the region-weather mapping and
-- measurements_silver_wide read their stations from here, and readings only
-- from publish_from on. Region aggregates, ML features, inference and social
-- read those, so they follow. In report mode nothing reads this view: it only
-- shows what enforce would publish (empty when no snapshot id was passed).

{%- set run_id = gold_routing_run_id(required=gold_routing_enforced()) %}

{% if run_id %}
select
  id_map.core_station_id,
  id_map.station_code,
  id_map.project_station_id,
  routing.publish_from
from {{ ref('int_station_id_map') }} id_map
join {{ source('respira_control', 'station_routing') }} routing
  on routing.run_id = '{{ run_id }}'
 and routing.station_code = id_map.station_code
 and routing.station_id = id_map.project_station_id
join {{ source('respira_control', 'station_routing_run') }} routing_run
  on routing_run.run_id = routing.run_id
where routing.is_public
  and routing.publish_from is not null
  and routing.publish_from <= routing_run.created_at
{% else %}
select
  id_map.core_station_id,
  id_map.station_code,
  id_map.project_station_id,
  null::timestamptz as publish_from
from {{ ref('int_station_id_map') }} id_map
where false
{% endif %}
