-- Every air-quality station respira_private serves must get an id from the
-- shared int_station_id_map (respira_control.station_id_registry).
--
-- respira_private does not number its own stations: it joins the same map as
-- respira_gold so a station keeps one id across both schemas. The join in
-- `stations` is an inner join, though, so a station missing from the map would
-- silently vanish from the institutional panel. That happens if the registry
-- sync missed it, or if gold's inventory or the map are ever narrowed to what
-- gold publishes (e.g. by routing gold's inputs to public stations only)
-- instead of covering every canonical station.

select
  stations.id as core_station_id,
  stations.code as station_code
from {{ ref('respira_private__int_air_quality_stations') }} stations
left join {{ ref('int_station_id_map') }} id_map
  on id_map.core_station_id = stations.id
where id_map.core_station_id is null
