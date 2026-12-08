# Station ids, station catalog and effective policy

`stations.id` is the id the API has always exposed. It used to be a
`row_number()` over `station_code`, so adding a station renumbered every station
sorted after it. It now comes from `respira_control.station_id_registry`
(tables defined in `pipelines/sql/05_respira_control.sql`).

## What runs on every `project_pipeline`

Before the project's dbt run, when `ProjectConfig.dbt_station_inventory_selector`
is set (it is for `respira_gold`):

1. `dbt run --selector project_respira_gold_station_inventory` rebuilds the
   inventory views (`int_air_quality_stations`, `int_station_catalog` and their
   project-level parents; all views).
2. `sync_station_inventory` (`pipelines/tasks/station_registry.py`) runs both
   syncs below in one REPEATABLE READ transaction whose first statement takes
   the registry lock, so both read the same snapshot: a station canonical
   commits in between is picked up by the next run instead of failing this one.
   - Registry: gives each new `station_code` an id from `station_id_seq`
     (`insert ... on conflict do nothing`, then read back); sets `retired_at` on
     codes that left the inventory, and clears it when a code comes back. Rows
     are never deleted and ids never reused. Refuses to run when the inventory
     is empty, and until the initial load wrote its
     `respira_control.station_id_registry_seed` row.
   - Catalog: replaces `respira_control.station_catalog` with
     `int_station_catalog` (upsert plus delete).
   - Logs and errors carry counts only, never station codes: they reach Prefect
     and Slack, and a code may belong to a private station. A database error
     in the registry, catalog or initial-load statements is re-raised as
     `StationInventoryError`, naming only the error class, SQLSTATE,
     constraint and relation (`pipelines/tasks/db_errors.py`), with no chained
     exception: the SQLAlchemy error prints the bound codes, and the driver's
     message can quote one.
   - One exception: the manual initial-load flow's report lists each code with
     its id, and names the codes behind an ambiguity, because the operator
     needs them to fix the source before the cutover. It runs by hand, sends
     nothing to Slack, and at cutover every code it reads is already in public
     gold.

`int_station_id_map` then reads ids from the registry. A station without a
registry row is left out of gold, and the `relationships` test on
`int_air_quality_stations.code` fails.

The same inventory stage runs before the project models in
`canonical_measurement_backfill` (`run_project_models_after`) and `dbt_build`.
Paths that run dbt without it (Makefile targets, a manual `dbt run`) are
covered by a pre-hook on gold `stations` and respira_private `stations`
(`dbt/macros/assert_station_id_registry_not_empty.sql`): with an empty registry
the rebuild fails before the table is replaced, instead of emptying it. A
station new since the last sync is simply left out until the next
`project_pipeline`.

## Effective policy

`respira_control.effective_station_policy` (`pipelines/sql/06_respira_control_views.sql`,
applied by `warehouse_bootstrap` after the tables) has one row per catalog
station:

| decision_source | when | is_public |
|---|---|---|
| `station` | a `station_publication_policy` row exists | that row's `is_public` |
| `source` | every source of the station has a `source_publication_policy` row | true only if all are public; `publish_from` = the latest |
| `default` | some source has no policy row, or the station has no sources | false |

`publish_from` is null whenever `is_public` is false. A future `publish_from` is
still `is_public = true`; consumers apply the date.

## Initial load (once per environment)

Seeds the registry with the ids gold exposes today, read from the database, so
no code or id is stored in Git.

1. Run `warehouse_bootstrap` (creates `respira_control`, the view and
   `station_id_registry_seed`).
2. Run the `station-registry-initial-load` deployment with its default
   `dry_run: true`, or locally
   `python -m pipelines.flows.station_registry_initial_load`. Read the report:
   pairs to insert, pairs already registered, registry-only codes, ambiguities,
   and the largest station id in use.
3. If there are no ambiguities, run it again with `dry_run: false`
   (`--apply` locally). It inserts the pairs, moves `station_id_seq` past the
   largest id, never backwards, and writes the `station_id_registry_seed` row.
   Rerunning it is a no-op apart from raising the floor.
4. Between deploying this code and step 3, `project_pipeline` fails at the
   registry step on purpose instead of numbering stations from 1. Run the load
   right after the deploy (before the next scheduled run, ideally).

The sequence floor is the largest id found in the registry, gold `stations`,
`station_readings_gold`, `station_inference_features` and `inference_results`.
The old `row_number()` numbering may have exposed ids above today's largest
whose rows are still in those tables; a new station must not inherit one. For
ids that only the webapp still references (contracts, alerts, action logs on a
station that left the inventory), pass `min_next_station_id` (or
`--min-next-station-id N`): new stations then start at N or above.

An empty or missing gold `stations` is refused: it usually means a failed or
empty rebuild. On a fresh environment (dev, CI), where gold is empty on
purpose, pass `confirm_empty_gold: true` (`--confirm-empty-gold`). It is
refused when gold has rows.

Any ambiguity aborts the run without writing: a missing or repeated code or id
in gold `stations`, a code registered with a different id, or an id registered
under a different code. Fix the source of the ambiguity and rerun the dry run.

## Tests

`tests/test_station_registry_postgres.py` runs against a real PostgreSQL
(concurrency, retirement, initial load, policy precedence, grants). It is
skipped unless `RESPIRA_TEST_PG_DSN` points at a throwaway database; it drops
and recreates `respira_control` there.
