-- respira_private is a superset of respira_gold, under the same ids.
--
-- Gold only publishes a subset of the stations; the institutional panel serves
-- all of them. A gold station missing from private, or present with a
-- different id, means Django would resolve the same station_id to different
-- stations depending on the schema it reads.

select
  gold.station_code,
  gold.id as gold_station_id,
  private.id as private_station_id
from {{ ref('stations') }} gold
left join {{ ref('respira_private__stations') }} private
  on private.station_code = gold.station_code
where private.id is distinct from gold.id
