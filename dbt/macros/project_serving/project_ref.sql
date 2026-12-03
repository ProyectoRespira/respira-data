{#-
  Shared serving logic for the per-project models (respira_gold, respira_private).

  Every macro in this folder holds the SQL of one project-scoped model and takes
  the project code. The model files under models/projects/<project>/ are thin
  wrappers: their config() plus a call to the macro. That way respira_private
  builds the same regions / stations / station_readings_gold contract Django
  reads from respira_gold without a second copy of the SQL.

  dbt model names are global, so the same model cannot exist twice. respira_gold
  predates multi-project serving and keeps its bare names (stations, regions,
  ...); any other project prefixes them with `<project_code>__`. Its relations
  still get the bare name in their own schema: see generate_alias_name.

  Project-independent inputs are referenced with a plain ref() inside the
  macros, not through project_ref. That includes int_station_id_map on purpose:
  station ids must be the same in every project, so all of them read the one
  map (and, through it, the station id registry) instead of numbering their
  own stations.
-#}
{% macro project_ref(project_code, model_name) -%}
  {%- if project_code == 'respira_gold' -%}
    {{- return(ref(model_name)) -}}
  {%- endif -%}
  {{- return(ref(project_code ~ '__' ~ model_name)) -}}
{%- endmacro %}
