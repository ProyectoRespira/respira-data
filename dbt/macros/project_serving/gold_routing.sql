{#-
  Station routing for respira_gold (DATA 06).

  respira_gold may only publish stations whose effective policy in the run's
  routing snapshot (respira_control.station_routing) is public, and only their
  data from publish_from onward. The pipeline freezes that snapshot before the
  project runs and passes its id as the `routing_run_id` var
  (pipelines/tasks/routing.py).

  Two modes, read from the `routing_mode` var and, when a caller does not pass
  it, from the ROUTING_MODE environment variable the pipeline's settings read
  too:

  * report (the default): gold is built exactly as before routing existed. The
    models below render the same SQL they always did; the snapshot is only
    reported. int_published_stations still shows what enforce would publish.
  * enforce: gold reads its stations from int_published_stations. Any dbt run
    of gold without a valid `routing_run_id` fails at compile time, and
    int_published_stations' pre-hook fails the run when the snapshot is missing
    or was not taken for enforcement, so every model built on it is skipped.

  The environment fallback is what makes enforcement fail closed: a gold build
  started by any other path (a backfill, dbt_build, a manual `dbt run` in the
  worker) runs in the deployment's mode, and in enforce mode it cannot build
  gold without naming a snapshot.

  respira_private never calls these macros: it keeps every station.

  Everything that raises does so only when `execute` is true. At parse time
  dbt renders every model, including on canonical runs that never build gold;
  failing there would take those runs down with a gold-only setting.
-#}

{% macro gold_routing_mode() -%}
  {%- set mode = (var('routing_mode', env_var('ROUTING_MODE', 'report')) or 'report') | string | trim -%}
  {%- if mode not in ('report', 'enforce') -%}
    {%- if execute -%}
      {{ exceptions.raise_compiler_error(
        "routing_mode / ROUTING_MODE must be 'report' or 'enforce', got '" ~ mode ~ "'."
      ) }}
    {%- endif -%}
    {#- Parse time only: an unknown value is treated as the stricter mode, so
        the graph already has the edges enforce needs. -#}
    {{ return('enforce') }}
  {%- endif -%}
  {{ return(mode) }}
{%- endmacro %}


{#- Every gold model that routes calls this, so in enforce mode each of them
    fails to compile without a snapshot id, not only int_published_stations. -#}
{% macro gold_routing_enforced() -%}
  {%- set enforced = gold_routing_mode() == 'enforce' -%}
  {%- if enforced -%}
    {%- do gold_routing_run_id(required=true) -%}
  {%- endif -%}
  {{ return(enforced) }}
{%- endmacro %}


{#-
  The snapshot id, validated because it is interpolated into SQL. Prefect flow
  run ids are UUIDs; local runs use `local-<uuid>`.
-#}
{% macro gold_routing_run_id(required=false) -%}
  {%- set run_id = (var('routing_run_id', '') or '') | string | trim -%}
  {%- if execute and run_id and not modules.re.fullmatch('[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}', run_id) -%}
    {{ exceptions.raise_compiler_error("routing_run_id is not a valid routing snapshot id.") }}
  {%- endif -%}
  {%- if execute and required and not run_id -%}
    {{ exceptions.raise_compiler_error(
      "ROUTING_MODE=enforce: respira_gold cannot be built without the routing_run_id "
      ~ "var. Run it through project_pipeline, which takes the routing snapshot first."
    ) }}
  {%- endif -%}
  {{ return(run_id) }}
{%- endmacro %}


{#-
  Pre-hook of int_published_stations (and of stations, as a second line).
  Enforce only; renders nothing in report mode, and dbt skips empty hooks.

  Without it, a run id with no snapshot (or a snapshot taken in report mode)
  would make int_published_stations empty and the stations table would be
  replaced with zero rows: the public map would go blank instead of the run
  failing.
-#}
{% macro assert_gold_routing_snapshot() -%}
  {%- if gold_routing_enforced() -%}
    {%- set run_id = gold_routing_run_id(required=true) -%}
do $$
begin
  if not exists (
    select 1
    from respira_control.station_routing_run
    where run_id = '{{ run_id }}'
      and mode = 'enforce'
  ) then
    raise exception 'ROUTING_MODE=enforce: routing snapshot {{ run_id }} does not exist or was not taken in enforce mode; respira_gold was not built.';
  end if;
  if not exists (
    select 1
    from respira_control.station_routing
    where run_id = '{{ run_id }}'
  ) then
    raise exception 'ROUTING_MODE=enforce: routing snapshot {{ run_id }} has no stations; respira_gold was not built.';
  end if;
end
$$
  {%- endif -%}
{%- endmacro %}
