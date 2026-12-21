-- Every station id respira_gold exposes is the id
-- respira_control.station_id_registry assigned to that station (DATA 08).
--
-- The registry never changes or reuses an id. stations is rebuilt from it on
-- every run, but station_readings_gold and station_inference_features are
-- incremental and keep rows keyed by the ids of earlier runs: an id there that
-- the registry never issued means stations were renumbered at some point, and
-- those rows now describe another station. Checked in every routing mode.
-- Rows report ids only, never station codes.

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
where not exists (
  select 1
  from {{ source('respira_control', 'station_id_registry') }} r
  where r.station_id = g.station_id
)
