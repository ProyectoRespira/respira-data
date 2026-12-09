{#-
  Pre-hook for project tables rebuilt from int_station_id_map (gold `stations`
  and respira_private `stations`).

  int_station_id_map inner-joins the registry, so with an empty
  respira_control.station_id_registry a rebuild would replace `stations` with
  zero rows and wipe the station_code -> id pairs the initial load needs. Paths
  that run the project's models without the registry sync (a Makefile target,
  a manual dbt run) hit this before the table is replaced and fail loudly
  instead. The schema is fixed: the pipeline and backend address
  respira_control by its literal name, never target-prefixed.
-#}
{% macro assert_station_id_registry_not_empty() -%}
do $$
begin
  if not exists (select 1 from respira_control.station_id_registry) then
    raise exception 'respira_control.station_id_registry is empty: run station_registry_initial_load, then project_pipeline, before rebuilding stations.';
  end if;
end
$$
{%- endmacro %}
