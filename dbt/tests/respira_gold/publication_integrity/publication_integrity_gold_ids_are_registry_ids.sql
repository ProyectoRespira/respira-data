-- Every station id respira_gold exposes is the id
-- respira_control.station_id_registry assigned to that station (DATA 08).
--
-- stations is rebuilt from the registry on every run, so each of its ids
-- must be the registry's id for that station_code.
--
-- station_readings_gold and station_inference_features are incremental and
-- keep rows keyed by the ids of earlier runs. Rows written before the
-- registry existed may use ids it never issued (old row_number() numbering
-- of stations that have since left the inventory); the initial load moved the
-- sequence past them and recorded where it started in
-- station_id_registry_seed.next_station_id. Every id at or above that point
-- was handed out by the registry, so one the registry does not know means gold
-- numbered a station by some other route, and those rows describe a station
-- the API cannot resolve. Without a seed row there is no boundary and only
-- stations is checked.
--
-- Checked in every routing mode. Rows report ids only, never station codes.

select 'stations' as relation, s.id as station_id
from {{ ref('stations') }} s
left join {{ source('respira_control', 'station_id_registry') }} r
  on r.station_code = s.station_code
where r.station_id is distinct from s.id

union all

select g.relation, g.station_id
from (
  select distinct 'station_readings_gold' as relation, station_id
  from {{ ref('station_readings_gold') }}

  union all

  select distinct 'station_inference_features', station_id
  from {{ ref('station_inference_features') }}
) g
join respira_control.station_id_registry_seed seed
  on g.station_id >= seed.next_station_id
where not exists (
  select 1
  from {{ source('respira_control', 'station_id_registry') }} r
  where r.station_id = g.station_id
)
