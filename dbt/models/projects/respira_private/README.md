# Tables in respira_private

Institutional serving for the panel: every air-quality station, public and
private, with its full canonical history. No inference, forecasts, features or
regional aggregates.

## Backend contract tables

`regions`, `stations` and `station_readings_gold`, with exactly the columns and
types of the respira_gold tables of the same name (see
`../respira_gold/README.md`): Django reads both schemas with the same models.

Only the private backend role (`BACKEND_PRIVATE_DB_ROLE`) may read this schema;
the public backend role has no grant on it. The schema and its grants are
provisioned by `warehouse_bootstrap`, not by these models, which carry no
grants of their own. They must be built by the same database user that runs the
bootstrap, since the private role's default privileges only cover tables that
user creates.

## How it differs from respira_gold

- **Same SQL.** Each project-scoped model is a macro in
  `dbt/macros/project_serving/`, called with the project code. The files here
  are thin wrappers named `respira_private__<name>`; `generate_alias_name`
  drops the prefix so the relations are `respira_private.stations` and so on.
  Outside the prod target every model shares one schema, so the prefix stays.
- **Its own project row.** `projects.csv`, `project_data_sources.csv` and
  `project_organizations.csv` register `respira_private` with every source.
  Meteostat is included only so `regions.has_weather_data` is computed the way
  gold computes it; weather stations are not exposed.
- **Same station ids.** `stations.id` comes from respira_gold's
  `int_station_id_map`, i.e. from `respira_control.station_id_registry`, never
  from a numbering of its own, so a station has the same id in both schemas.
  project_pipeline syncs the registry once per run, from gold's station
  inventory, before either project builds. That inventory and the map must
  therefore cover every canonical air-quality station, not only the ones gold
  publishes.
  `private_stations_have_shared_ids` and
  `private_stations_cover_gold_with_same_ids` fail otherwise.
- **Same incremental contract.** `station_readings_gold` merges on
  `(station_id, date_localtime)`, so a retried run does not duplicate rows.
- **Readings are not held.** Gold publishes readings only for stations whose
  status is `active`, which includes backoffice holds recorded in
  `respira_webapp.station_overrides`. Here `station_readings_gold` keeps every
  air-quality station's readings regardless of status (the macro's
  `only_active_stations=false`): a publication hold must not punch a hole in
  the institution's history. `stations.is_station_on` still reflects the hold.
- **Only the contract tables live here.** The intermediate views
  (`respira_private__int_*`) are built in the `intermediate` schema, which has
  no backend grants, so the private role sees only `regions`, `stations` and
  `station_readings_gold`.
- **Backfills.** `station_readings_gold` is incremental with a 2-day lookback,
  like gold's; history backfilled before that window needs a full refresh of
  the model in both projects (see `pipelines/README.md`).

## Running

`project_pipeline(project_code=respira_gold)` builds this project right after
gold, in the same flow run (`downstream_projects` in
`pipelines/config/projects.py`). Selectors: `project_respira_private` and
`project_respira_private_tests`.

The two projects do not block each other:

- Gold's inference runs only after both projects are built, so an ML failure
  does not leave this project stale.
- A failure of this project's build does not stop gold's inference.
- A failed **gold** build skips this project: its only gold parent is
  `int_station_id_map` (check with `dbt ls --selector project_respira_private
  --output json`), and after a failed gold build that view may be missing or
  on an older definition, so the ids published here could disagree with the
  registry.

Each failure is alerted under its own project, and the flow run fails once
every independent stage has run.
