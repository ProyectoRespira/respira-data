{#-
  Helpers for the publication integrity tests in
  tests/respira_gold/publication_integrity (DATA 08).

  Those tests check respira_gold against the run's routing snapshot
  (respira_control.station_routing) directly, not against
  int_published_stations, which gold itself is built from (DATA 06): a test
  that compares a model's output with that model's own input cannot catch a
  bug in it.

  The macros only output text (no return()), so the tests can also be rendered
  outside dbt by the pytest harness in
  tests/test_publication_integrity_dbt_postgres.py and run against PostgreSQL.

  The mode and run id are read like DATA 06 reads them: the `routing_mode`
  and `routing_run_id` vars the pipeline passes, falling back to the
  ROUTING_MODE environment variable. After DATA 06 is merged these can defer
  to gold_routing_mode() / gold_routing_run_id().
-#}

{#- 'enforce' or 'report'. An unknown value counts as enforce, the stricter
    reading: the tests then fail instead of only warning. -#}
{% macro publication_integrity_mode() -%}
  {%- set mode = (var('routing_mode', env_var('ROUTING_MODE', 'report')) or 'report') | string | trim -%}
  {{- 'report' if mode == 'report' else 'enforce' -}}
{%- endmacro %}


{#- The run's routing snapshot id, or nothing. It is interpolated into SQL, so
    anything that is not a snapshot id fails compilation (not parsing, which
    every dbt command does, canonical runs included). -#}
{% macro publication_integrity_run_id() -%}
  {%- set run_id = (var('routing_run_id', '') or '') | string | trim -%}
  {%- if execute and run_id and modules.re.fullmatch('[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}', run_id) is none -%}
    {{- exceptions.raise_compiler_error('routing_run_id is not a valid routing snapshot id.') -}}
  {%- endif -%}
  {{- run_id -}}
{%- endmacro %}


{#- Stations gold may publish in the run: public in the snapshot, with a
    publish_from not later than the moment the snapshot was taken. Ids only. -#}
{% macro publication_integrity_published_stations(run_id) -%}
  select
    routing.station_id,
    routing.publish_from
  from respira_control.station_routing as routing
  join respira_control.station_routing_run as routing_run
    on routing_run.run_id = routing.run_id
  where routing.run_id = '{{ run_id }}'
    and routing.is_public
    and routing.publish_from is not null
    and routing.publish_from <= routing_run.created_at
{%- endmacro %}
