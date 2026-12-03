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
2. `sync_station_id_registry` (`pipelines/tasks/station_registry.py`):
   - gives each new `station_code` an id from `station_id_seq`
     (`insert ... on conflict do nothing`, then read back);
   - sets `retired_at` on codes that left the inventory, and clears it when a
     code comes back. Rows are never deleted and ids never reused.
   - refuses to run when the inventory is empty, and when the registry is empty
     while gold `stations` already has rows (the initial load has not run).
3. `sync_station_catalog` replaces `respira_control.station_catalog` with
   `int_station_catalog` (upsert plus delete, one transaction).

`int_station_id_map` then reads ids from the registry. A station without a
registry row is left out of gold, and the `relationships` test on
`int_air_quality_stations.code` fails.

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

1. Run `warehouse_bootstrap` (creates `respira_control` and the view).
2. Run the `station-registry-initial-load` deployment with its default
   `dry_run: true`, or locally
   `python -m pipelines.flows.station_registry_initial_load`. Read the report:
   pairs to insert, pairs already registered, registry-only codes, ambiguities.
3. If there are no ambiguities, run it again with `dry_run: false`
   (`--apply` locally). It inserts the pairs and moves `station_id_seq` past the
   largest id, never backwards. Rerunning it is a no-op.
4. Between deploying this code and step 3, `project_pipeline` fails at the
   registry step on purpose instead of numbering stations from 1. Run the load
   right after the deploy (before the next scheduled run, ideally).

Any ambiguity aborts the run without writing: a missing or repeated code or id
in gold `stations`, a code registered with a different id, or an id registered
under a different code. Fix the source of the ambiguity and rerun the dry run.

## Tests

`tests/test_station_registry_postgres.py` runs against a real PostgreSQL
(concurrency, retirement, initial load, policy precedence, grants). It is
skipped unless `RESPIRA_TEST_PG_DSN` points at a throwaway database; it drops
and recreates `respira_control` there.
