# Routing cutover runbook (DATA 09, #116)

How to switch respira_gold from "every station" to "only stations a policy
publishes" without any institution losing access and without reopening
private data. Run it in Demo first, then in prod (differences at the end).

What changes, in one line per side:

- **respira-data**: source policies are loaded, `ROUTING_MODE` goes from
  `report` to `enforce` (DATA 06, #113), and the reconciliation (DATA 07,
  #114) removes from gold whatever is not published.
- **respira-webapp**: the public API reads `effective_station_policy` and
  hides non-public stations immediately, failing closed (WEB 04); senders and
  followers follow the policy (WEB 07); institutions read `respira_private`
  through their own credential (WEB 05, WEB 06).

Product decision (2026-12-21): `airelibre_airbyte`, `fiuna_airbyte`,
`mades_open_airbyte` and `respira_airbyte` start **public**, with a
`publish_from` (2000-01-01 UTC) earlier than any data, so **nothing visible
changes at cutover**. Privacy is then managed per station in the Admin, where
a station policy overrides its sources. An unknown source stays private.

The tools this runbook uses:

| Tool | What it does | Writes? |
|---|---|---|
| `warehouse-bootstrap` (deployment) | DDL and grants of `respira_control` / `respira_private` | DDL, grants |
| `source-policy-initial-load` (deployment) / `python -m pipelines.flows.source_policy_initial_load` | loads the four source policies with Admin-shaped audit rows; dry run by default | policies, audit |
| `routing-cutover-check` (deployment) / `python -m pipelines.flows.routing_cutover_check` | compares the latest routing snapshot with gold, and checks `respira_private` covers gold | nothing |
| `project-pipeline-respira_gold` (deployment, :20 every hour) | takes the routing snapshot, builds gold and private | gold, private, snapshot |

Exit status of the check CLI: `0` passed, `1` blocked (data or access would be
lost), `2` could not check (no snapshot, stale snapshot, database error). The
check's Prefect logs show station ids only; the CLI also prints codes, so use
the CLI when you need to know which station.

## Roles

| Who | Does |
|---|---|
| **Owner** (admin on GitHub, respira-iac and the env secrets) | merges PRs, `tofu apply` in respira-iac, edits the env secrets, Admin decisions as superuser, go/no-go at each gate |
| **Operator** (VPN + `ssh respira-demo`) | runs the Prefect deployments, the CLI checks and the SQL below, and reports results to the Owner |

Both can be the same person. Every step marked **Owner** is manual and cannot
be done from the VM.

## Ground rules

1. **The gate is the check.** Nothing that hides data (WEB 04, `enforce`) is
   deployed while `routing-cutover-check` is blocked, unless the Owner accepted
   each blocked station by code (`--accept CODE`).
2. **Never set `ROUTING_MODE=report` once `enforce` has run.** Report mode
   rebuilds gold with every station, which republishes private ones. Rollback
   pauses publication instead (see [Rollback](#rollback)).
3. **The env secret is the source of truth.** `ENV_FILE_DEMO` /
   `ENV_FILE_PROD` (GitHub secrets of respira-data) are written to the VM on
   every deploy. A change made only in `.env.demo` on the VM is reverted by the
   next deploy.
4. **No station is made private in the Admin until WEB 02 (#349) and WEB 06
   (#353) are live.** Until then the institution panel reads gold, so a
   contracted station that leaves gold disappears from its institution's
   panel.
5. Merge one PR at a time and wait for its deploy to finish (look for
   `[4/4]` and `Done. PASS` in the deploy log, not only a green job). Merge
   windows at HH:40 UTC, between the :20 project run and the :05 canonical
   run.
6. Not on a Monday between 03:00 and 06:00 UTC in Demo (06:00–09:00 UTC in
   prod): Azure patches and may reboot the VM, and a worker restart
   re-registers every deployment.

## Shell helpers on the VM

After `ssh respira-demo` (VPN first), define these once per session:

```bash
# Prefect CLI in the worker
pf() { docker exec respira-data-prefect_worker-1 prefect "$@"; }

# Run a pipelines module in the app container, as the pipeline user (dbtuser)
cli() { docker exec -e PYTHONPATH=/app:/app/src respira-data-app-1 python -m "$@"; }

# Read-only SQL as dbtuser: one statement from stdin, rows printed, never commits
sql() {
  docker exec -i -e PYTHONPATH=/app:/app/src respira-data-app-1 python -c '
import sys
from sqlalchemy import text
from pipelines.config.settings import RuntimeSettings
from pipelines.tasks.db import get_engine
with get_engine(RuntimeSettings()).connect() as conn:
    conn.exec_driver_sql("set transaction read only")
    result = conn.execute(text(sys.stdin.read()))
    if result.returns_rows:
        print(" | ".join(result.keys()))
        for row in result:
            print(" | ".join("" if v is None else str(v) for v in row))
'
}

# Same, committing. Only where this runbook says so; one statement per call.
sql_write() {
  docker exec -i -e PYTHONPATH=/app:/app/src respira-data-app-1 python -c '
import sys
from sqlalchemy import text
from pipelines.config.settings import RuntimeSettings
from pipelines.tasks.db import get_engine
with get_engine(RuntimeSettings()).begin() as conn:
    conn.execute(text(sys.stdin.read()))
print("committed")
'
}

# manage.py in the webapp backend
dj() { docker exec respira-webapp-backend-1 python manage.py "$@"; }
```

Use them as `sql <<'SQL' ... SQL`. Keep percent signs out of the SQL.

---

# Demo

## Phase 0 — Preconditions

- [ ] **respira-data `dev`**, deployed to Demo, in this order: DATA 01–05
      (#118–#122, done 2026-12-09), DATA 06 (#113), DATA 07 (#114), DATA 08
      (#115), and this PR (the two DATA 09 flows). `ROUTING_MODE` is still
      `report`, so gold is unchanged.
- [ ] The worker registered the new deployments:

  ```bash
  pf deployment ls | grep -E 'source-policy-initial-load|routing-cutover-check'
  ```

- [ ] **respira-webapp** PRs, status at the time of writing:

  | PR | Item | Needed before | State |
  |---|---|---|---|
  | #359 | institution sections (base of the stack) | #360 | open |
  | #360 | WEB 01 `station_code` + `backfill_station_codes` | Phase 2 | open |
  | #362 | WEB 03 publication Admin (`apply_policy_changes`) | Phase 3 | open |
  | #369 | WEB 05 `private_data` + `check_private_data` | Phase 1 | open |
  | #363 | WEB 04 fail-closed public guard | Phase 5 (after the policies) | draft |
  | #367 | WEB 07 followers and senders follow the policy | Phase 5 (after WEB 04) | draft |
  | #349 | WEB 02 FKs to `station_code` | Phase 6 per the epic; ground rule 4 at the latest | not implemented |
  | #353 | WEB 06 institution routes read private | Phase 6 per the epic; ground rule 4 at the latest | not implemented |
  | #355 | WEB 08 cache, session, logs | Phase 6 per the epic | not implemented |
  | #356 | WEB 09 isolation suite | Phase 6 per the epic | not implemented |

  The epic (#117) orders every WEB item before `enforce`. With the product
  decision no station leaves gold at cutover, so WEB 02/06/08/09 only become
  hard blockers for the first station made private (ground rule 4). Cutting
  over before they are live is the Owner's call; record it in #116.
- [ ] **respira-iac #14** merged (creates the `backend_private_reader` login).
- [ ] Baseline of what gold exposes today (Operator; kept for the
      verification and for rollback):

  ```bash
  sql_write <<'SQL'
  create table ops.gold_stations_before_enforce as
  select id, station_code, now() as taken_at from respira_gold.stations
  SQL
  sql <<'SQL'
  select count(*) as gold_stations from ops.gold_stations_before_enforce
  SQL
  ```

## Phase 1 — Private role and grants

- [ ] **Owner**: `tofu apply` of respira-iac #14 in the nonproduction root
      with the new role's password (ephemeral `TF_VAR_application_passwords`,
      as for the other roles). Store the password in the password manager.
- [ ] Operator: re-run the bootstrap so the role gets its grants. It fails on
      purpose if a backend role is a superuser, a member of `dbtuser`, or has
      `pg_read_all_data`.

  ```bash
  pf deployment run 'warehouse_bootstrap/warehouse-bootstrap' --watch
  ```

  A "Role backend_private_reader not found; skipping" notice in the log means
  the role is missing: stop and check the apply.
- [ ] Verify (all three must hold):

  ```bash
  sql <<'SQL'
  select
    has_table_privilege('backend_private_reader', 'respira_private.stations', 'SELECT') as private_reads_private,
    has_schema_privilege('backenduser', 'respira_private', 'USAGE') as public_reaches_private,
    has_schema_privilege('backend_private_reader', 'respira_control', 'USAGE') as private_reaches_control
  SQL
  ```

  Expected: `true | false | false`.
- [ ] **Owner**: set `BACKEND_PRIVATE_POSTGRES_USER=backend_private_reader`
      and `BACKEND_PRIVATE_POSTGRES_PASSWORD` in the webapp's Demo env secret;
      merge WEB 05 (#369) and wait for the deploy.
- [ ] Operator: `dj check_private_data` succeeds.

## Phase 2 — Webapp up to the publication Admin

- [ ] **Owner**: merge #359, then #360 (WEB 01), each after the previous
      deploy finished.
- [ ] Operator: `dj backfill_station_codes --list`, review with the Owner,
      then `dj backfill_station_codes --apply`, then
      `dj backfill_station_codes --check` must pass.
- [ ] **Owner**: merge #362 (WEB 03). The Admin shows "Station publication"
      with every station "Private · default", and "Source policies" empty.
      **Do not merge #363 (WEB 04) yet**: without policies it would hide
      every station.

## Phase 3 — Initial source policy load

The load writes each policy and its audit row in one transaction, exactly as
the Admin's `apply_policy_changes` does, so the Admin's history reads the same.
It refuses to replace a policy that already exists with another value (for
example one a superuser set in the Admin) unless `force` is set, and fails if
a source feeds no catalog station.

- [ ] Sources in the catalog (source codes are not sensitive):

  ```bash
  sql <<'SQL'
  select source_code, count(*) as stations
  from respira_control.station_catalog, unnest(source_codes) as source_code
  group by source_code order by source_code
  SQL
  ```

  Any source other than the four is private by default: its stations will
  show up as blocking in Phase 4.
- [ ] Dry run (writes nothing; replace the email with the Operator's):

  ```bash
  cli pipelines.flows.source_policy_initial_load --actor you@example.org
  ```

  Read the report: four `insert public from 2000-01-01T00:00:00+00:00`, no
  `CONFLICT`, and the effective counts before and after. `default_private`
  after the load is the number of stations that still have a source without a
  policy. Exit status 1 with `REFUSED` means nothing was written: a conflict
  (review it in the Admin with the Owner; `--force` only if the Owner says the
  Admin value must be replaced) or an unknown source.
- [ ] **Owner** go. Apply, through Prefect so the run stays in its history:

  ```bash
  pf deployment run 'source_policy_initial_load/source-policy-initial-load' \
    --params '{"actor": "you@example.org", "dry_run": false}' --watch
  ```

  (or `cli pipelines.flows.source_policy_initial_load --actor you@example.org --apply`).
  Running it again reports `unchanged` four times and writes nothing.
- [ ] Verify policies and audit:

  ```bash
  sql <<'SQL'
  select p.source_code, p.is_public, p.publish_from, p.updated_by,
         a.id as audit_id, a.previous_is_public, a.new_is_public, a.changed_at = p.updated_at as same_tx
  from respira_control.source_publication_policy p
  left join respira_control.station_publication_policy_audit a
    on a.scope = 'source' and a.target_code = p.source_code
  order by p.source_code, a.id
  SQL
  ```

  Expected: four rows, `is_public = true`, one audit row each with
  `previous_is_public` empty, `new_is_public = true`, `same_tx = true`. The
  Admin's "Source policies" and audit history show the same.
- [ ] Take a fresh routing snapshot (report mode; gold does not change):

  ```bash
  pf deployment run 'project_pipeline/project-pipeline-respira_gold' --watch
  sql <<'SQL'
  select run_id, mode, created_at, public_count, private_count, default_private_count
  from respira_control.station_routing_run order by created_at desc limit 3
  SQL
  ```

  Expected: newest row `mode = report`, `public_count` = stations from the
  dry run's "after", `default_private_count` the leftover.

## Phase 4 — Gates: comparison and private readiness

- [ ] Run the check (CLI, to see codes):

  ```bash
  cli pipelines.flows.routing_cutover_check; echo "exit=$?"
  ```

  The report has two parts.

  **Routing snapshot vs respira_gold**:
  - `[1] stations in gold that would stop being public`: must be 0. Each
    entry names the station and why (private by default, private by policy,
    `publish_from` after the snapshot, id not in the snapshot, id under
    another code).
  - `[2] published stations missing from gold stations`: informational (a
    station gold leaves out today, e.g. without readings). Not blocking.
  - `[3] published stations with gold rows before publish_from`: must be 0.

  **respira_private readiness**:
  - the private role can read `respira_private`;
  - `[1]` gold stations missing from private, `[2]` id mismatches, `[3]`
    stations whose private readings in the last 72 h of gold are fewer or older
    than gold's: all 0. Private keeps stations on hold, so it may have more,
    never fewer.
- [ ] If it is **blocked**, decide each station with the Owner:
  - It must stay public: the Owner gives it a public station policy in the
    Admin (bulk action "publish", `publish_from` 2000-01-01 00:00 UTC). Then
    take a fresh snapshot (Phase 3, last step) and rerun the check.
  - It is meant to leave gold (a private station that was public by
    accident): the Owner gives it a private station policy in the Admin and
    accepts it explicitly. Ground rule 4 applies: only with WEB 02 and WEB 06
    live, or if no institution has a contract on it:

    ```bash
    cli pipelines.flows.routing_cutover_check --accept CODE1 --accept CODE2
    ```

    Write the accepted codes in #116.
  - Private lags: wait for the next :20 run and rerun. If it still lags, stop:
    `respira_private` needs fixing (DATA 05) before anything else.
- [ ] `exit=2` with "differs from the current effective policy": a policy or
      the catalog changed after the snapshot. Take a fresh snapshot and rerun.
- [ ] Gate passed: `PASSED`, `exit=0`. Paste the report into #116.

## Phase 5 — Public guards (WEB 04, WEB 07)

WEB 04 hides exactly what `enforce` will remove (it applies the same policy,
with `now()` instead of the snapshot time), so it goes live only after the
Phase 4 gate passed.

- [ ] **Owner**: take #363 (WEB 04) out of draft, merge, wait for the deploy.
- [ ] Verify the public API: the station list returns 200 (never 503) and
      has as many stations as `[published by the snapshot]` in the check
      report; a station detail, the map and nearest-station answer as before.
- [ ] **Owner**: take #367 (WEB 07) out of draft, merge, wait for the deploy.
      Senders re-read the policy at send time; with the policies loaded, the
      next alert and push runs behave as before.
- [ ] Remaining WEB items (WEB 02, 06, 08, 09) merged here if the Owner
      decided to follow the epic order strictly (Phase 0).

## Phase 6 — Enforce (DATA 06)

- [ ] Right after a :20 run finished, rerun the gate on its snapshot:

  ```bash
  cli pipelines.flows.routing_cutover_check   # plus the --accept codes, if any
  ```

  Only with `PASSED` continue.
- [ ] **Owner**: edit the respira-data GitHub secret `ENV_FILE_DEMO` (it is
      the base64 of `.env.demo`) to add:

  ```
  ROUTING_MODE=enforce
  ROUTING_ENFORCE_MIN_PUBLIC_STATIONS=<published count from the check, minus a small margin>
  ```

  then re-run the Demo deploy workflow so the VM's `.env.demo` is rewritten
  and the app and worker containers are recreated.
- [ ] Verify both containers see it:

  ```bash
  docker exec respira-data-prefect_worker-1 printenv ROUTING_MODE
  docker exec respira-data-app-1 printenv ROUTING_MODE
  ```

  Both `enforce`.
- [ ] Run the project pipeline by hand (or wait for :20) and watch it:

  ```bash
  pf deployment run 'project_pipeline/project-pipeline-respira_gold' --watch
  ```

  It must end `Completed`. It fails closed on purpose when the snapshot has
  fewer public stations than `ROUTING_ENFORCE_MIN_PUBLIC_STATIONS`, or when
  gold would be built without a snapshot; in either case gold is not touched.
  See [Rollback](#rollback).
- [ ] The snapshot is an enforce one:

  ```bash
  sql <<'SQL'
  select run_id, mode, created_at, public_count, private_count, default_private_count, applied_at
  from respira_control.station_routing_run order by created_at desc limit 3
  SQL
  ```

## Phase 7 — First reconciliation (DATA 07) and verification

DATA 07 (#114) deletes from gold's incremental tables what the enforce run no
longer publishes, rebuilds the affected aggregates, and records `applied_at`
on the snapshot it reconciled to. Run it as #114 documents (as part of the
project pipeline or on its own). With the product decision and no accepted
stations there is nothing to remove; the reconciliation must still complete
and mark the snapshot applied.

- [ ] The reconciliation finished; its run is `Completed`, and the latest
      enforce snapshot has `applied_at` set (query of Phase 6).
- [ ] The gate, **without any `--accept`**, passes: after reconciliation
      `[1]` and `[3]` are 0 by construction, accepted stations included.

  ```bash
  cli pipelines.flows.routing_cutover_check; echo "exit=$?"
  ```

- [ ] Gold holds exactly the published stations of the latest enforce
      snapshot, in every station-keyed table:

  ```bash
  sql <<'SQL'
  with run as (
    select run_id, created_at from respira_control.station_routing_run
    where mode = 'enforce' order by created_at desc limit 1
  ),
  published as (
    select r.station_id from respira_control.station_routing r
    join run using (run_id)
    where r.is_public and r.publish_from <= run.created_at
  )
  select
    (select count(*) from respira_gold.stations) as gold_stations,
    (select count(*) from published) as published,
    (select count(*) from respira_gold.stations
      where id not in (select station_id from published)) as unpublished_stations,
    (select count(distinct station_id) from respira_gold.station_readings_gold
      where station_id not in (select station_id from published)) as unpublished_readings,
    (select count(distinct station_id) from respira_gold.station_inference_features
      where station_id not in (select station_id from published)) as unpublished_features,
    (select count(distinct station_id) from respira_gold.inference_results
      where station_id not in (select station_id from published)) as unpublished_inference
  SQL
  ```

  Expected: `gold_stations = published`, every `unpublished_*` 0.
- [ ] Ids did not move, and only accepted stations left gold:

  ```bash
  sql <<'SQL'
  select b.station_code, b.id as id_before, s.id as id_now
  from ops.gold_stations_before_enforce b
  left join respira_gold.stations s using (station_code)
  where s.id is distinct from b.id
  SQL
  ```

  Expected: no rows, or exactly the accepted codes with `id_now` empty.
- [ ] Private still has every station:

  ```bash
  sql <<'SQL'
  select (select count(*) from respira_private.stations) as private_stations,
         (select count(*) from respira_control.station_catalog) as catalog_stations
  SQL
  ```

- [ ] The run's dbt tests include DATA 06's `routing_no_unpublished_station_in_gold`
      and `routing_no_reading_before_publish_from`, and DATA 08's (#115)
      integrity tests: all `PASS` in the project pipeline log.
- [ ] Webapp: public station list count unchanged; `dj check_private_data`
      OK; an institution user with an active contract opens the panel and
      sees its stations.
- [ ] Watch the next two :20 runs: `Completed`, `mode = enforce`, counts
      stable.

## Phase 8 — Revoke incompatible legacy grants

Private stations' data lives in `airbyte`, `staging`, `intermediate`, `core`,
`silver`, `ops` and `respira_private`, and, through views, in `respira_gold`
itself: gold's `int_*` models (`int_air_quality_stations`,
`int_station_catalog`, `int_project_stations`, `int_station_id_map`,
`int_station_regions`, ...) are **views in `respira_gold` over every station**.
A view runs with its owner's (dbtuser's) privileges, so whoever can `SELECT` it
reads every station's metadata, private ones included, whatever routing does
to the serving tables. The webapp's public credential needs only these gold
relations: `stations`, `regions`, `station_readings_gold`,
`region_readings_gold`, `inference_runs`, `inference_results` (read) and
`station_overrides` (read/write, granted by the bootstrap).

- [ ] Audit: every non-superuser role that can read a relation in a schema
      holding private data, and every `respira_gold` relation readable beyond
      the public allowlist:

  ```bash
  sql <<'SQL'
  select r.rolname, n.nspname as schema_name,
         count(c.oid) as readable_relations,
         string_agg(c.relname, ', ' order by c.relname)
           filter (where n.nspname = 'respira_gold') as gold_relations
  from pg_roles r
  cross join pg_namespace n
  join pg_class c on c.relnamespace = n.oid and c.relkind in ('r', 'p', 'v', 'm', 'f')
  where not r.rolsuper
    and r.rolname !~ '^pg_'
    and r.rolname <> current_user
    and n.nspname in ('airbyte', 'staging', 'intermediate', 'core', 'silver', 'ops',
                      'respira_private', 'respira_gold')
    and has_schema_privilege(r.oid, n.oid, 'USAGE')
    and has_table_privilege(r.oid, c.oid, 'SELECT')
    and not (n.nspname = 'respira_gold' and c.relname in (
      'stations', 'regions', 'station_readings_gold', 'region_readings_gold',
      'inference_runs', 'inference_results', 'station_overrides'))
  group by r.rolname, n.nspname
  order by 1, 2
  SQL
  ```

  Plus `PUBLIC` grants and default privileges in those schemas:

  ```bash
  sql <<'SQL'
  select 'schema' as kind, n.nspname, null::text as relname, a.privilege_type
  from pg_namespace n, aclexplode(n.nspacl) a
  where a.grantee = 0 and n.nspname in ('airbyte', 'staging', 'intermediate', 'core',
        'silver', 'ops', 'respira_private', 'respira_gold', 'respira_control')
  union all
  select 'relation', n.nspname, c.relname, a.privilege_type
  from pg_class c join pg_namespace n on n.oid = c.relnamespace, aclexplode(c.relacl) a
  where a.grantee = 0 and n.nspname in ('airbyte', 'staging', 'intermediate', 'core',
        'silver', 'ops', 'respira_private', 'respira_gold', 'respira_control')
  order by 1, 2, 3
  SQL
  sql <<'SQL'
  select pg_get_userbyid(d.defaclrole) as creator, n.nspname, d.defaclobjtype,
         case when a.grantee = 0 then 'PUBLIC' else pg_get_userbyid(a.grantee) end as grantee,
         a.privilege_type
  from pg_default_acl d
  left join pg_namespace n on n.oid = d.defaclnamespace,
  aclexplode(d.defaclacl) a
  order by 1, 2, 4
  SQL
  ```

- [ ] Classify each hit:

  | Grantee | In | Verdict |
  |---|---|---|
  | `backenduser` | any of the canonical schemas, `respira_private`, or a `respira_gold` relation outside the allowlist (the `int_*` views, `int_published_stations`, `measurements_silver_wide`, `weather_stations`, `region_weather_hourly`, `station_inference_features`, `inference_*` staging) | **incompatible**: revoke |
  | `PUBLIC` | any of those schemas or relations | **incompatible**: revoke |
  | `backend_private_reader` | anything but `respira_private` | **incompatible** (the bootstrap already fails on it) |
  | `dbtuser`, `airbyteuser`, `respira_owner`, `django_migrator` | their own schemas | expected |
  | `respira_readonly` | anything | **Owner decides**: unknown consumer; revoke unless it is internal |
  | human readers `*_ro`, admins `*_adm` / `katya_dev` | everything, including `respira_private` (respira-iac `postgresql-readonly-access` grants SELECT on every application schema plus default privileges for `dbtuser`) | **Owner decides**, in respira-iac (a hand revoke is re-granted by the next plan) |

- [ ] Revoke what is incompatible **in the canonical schemas** (one
      statement per call; repeat per schema and grantee). Run as `dbtuser`,
      which owns these schemas; a revoke by a role that did not grant prints a
      warning and does nothing, so re-run the audit afterwards and, for what
      remains, run the same statements as the grantor (`respiraadmin`).

  ```bash
  sql_write <<'SQL'
  revoke all on all tables in schema silver from backenduser
  SQL
  sql_write <<'SQL'
  revoke usage on schema silver from backenduser
  SQL
  sql_write <<'SQL'
  alter default privileges in schema silver revoke all on tables from backenduser
  SQL
  ```

- [ ] **Do not revoke by hand in `respira_gold`.** dbt drops and recreates
      every gold relation on each run, and they get their grants from
      `dbtuser`'s default privileges in `respira_gold`; a hand revoke on an
      `int_*` view is undone at the next :20, and revoking the default
      privilege would remove `stations` and the other serving tables from the
      webapp at the next run. The durable fix is a dbt change (build gold's
      `int_*` views in `intermediate`, as `respira_private` already does, or
      grant only the serving models with dbt `grants` and drop the blanket
      default privilege), tracked with DATA 08 (#115). Once it is deployed,
      revoke the blanket default privilege and re-run this audit.
- [ ] Re-run `warehouse-bootstrap` (it re-asserts the control and private
      contract and fails if a backend role still reaches too far) and the
      audit; paste both into #116.

## Rollback

When: an enforce run fails, gold lost stations it should not have, the
reconciliation keeps failing, or the public API answers 503.

The rule: **pause publication, keep the block, never republish
automatically.**

1. **Pause publication.** Stop gold from being rebuilt:

   ```bash
   pf deployment schedule ls 'project_pipeline/project-pipeline-respira_gold'
   pf deployment schedule pause 'project_pipeline/project-pipeline-respira_gold' <schedule_id>
   pf deployment schedule ls 'social_broadcast/social-broadcast'
   pf deployment schedule pause 'social_broadcast/social-broadcast' <schedule_id>
   ```

   Cancel a project run in progress from the Prefect UI. Do not run
   `canonical-measurement-backfill` with `run_project_models_after`,
   `dbt_build` or any Makefile `run-*` target while paused. Gold stays as the
   last enforce run left it: stale, but only with published stations.
   A worker restart (any deploy, the Monday reboot) re-registers the
   deployments with their schedules active: re-pause after one. That is not a
   leak, because of step 2; it only resumes runs.
2. **Keep the block.**
   - `ROUTING_MODE` stays `enforce` in the env secret. Never set it back to
     `report` (ground rule 2).
   - Policies stay as they are; WEB 04 and WEB 07 stay deployed. The public
     API keeps hiding whatever the policy makes non-public, whatever gold
     holds, and fails closed (503) if it cannot read the policy.
   - If the respira-data image itself has to go back to a version without
     DATA 06, keep `ROUTING_MODE=enforce`: that `project_pipeline` rejects
     `enforce` and fails closed, so gold stays frozen. But that version's
     backfill and `dbt_build` ignore `ROUTING_MODE` and would rebuild gold
     with every station: do not run them on it.
3. **Fix forward.**
   - Wrong decision for a station: the Owner changes its policy in the Admin
     (audited). Wrong source policy: same, in "Source policies". Never delete
     audit rows (the table rejects it anyway).
   - Pipeline bug: fix it in DATA 06/07 and deploy.
   - Then take a snapshot, run the gate, and only with `PASSED` resume the
     schedules (`pf deployment schedule resume <deployment> <schedule_id>`).
4. **Never republish automatically.** A station that left gold comes back
   only when a superuser gives it a public policy with a `publish_from` in the
   Admin; the next run publishes it from that date (DATA 07 backfills only
   from `publish_from`). Nothing in this runbook re-adds stations by itself.

Before Phase 5 everything is additive and nothing is hidden: the policies can
stay (report mode ignores them) and the webapp PRs up to WEB 03 only read.

---

# Prod

Same phases, same order, with these differences.

- **respira_control does not exist in prod yet.** First release `dev` to
  `main` and run the DATA 01–05 rollout of #117 (comment "Runbook de rollout
  en Demo"): `warehouse-bootstrap`, `station-registry-initial-load` (dry run,
  then apply; never `confirm_empty_gold`), the first report-mode snapshot and
  the first `respira_private` build. WEB 04 answers 503 on every station
  endpoint where `respira_control` is missing, so WEB 03/04 cannot deploy to
  prod before this.
- **Access**: the prod VM instead of `respira-demo`; check the container
  names with `docker ps` before defining the helpers. The webapp backend may
  have another container name.
- **Secrets**: the env secret is `ENV_FILE_PROD` and the deploy is the
  manual `deploy-to-prod` workflow (allowed users only). The webapp's prod env
  secret gets the private credentials.
- **respira-iac #14**: `tofu apply` in the production access root, with its
  own password.
- **Sources**: check Phase 3's catalog query first. If a source is not in the
  prod catalog (for example `respira_airbyte`), the load refuses: run it with
  `--source` for the ones that exist, and load the missing one later in the
  Admin, before any of its stations appear.
- **Conflicts**: never `--force` in prod without reading the conflicting
  policy's audit history with the Owner.
- **`ROUTING_ENFORCE_MIN_PUBLIC_STATIONS`**: set from prod's own published
  count.
- **Windows**: prod is patched Mondays 06:00–09:00 UTC; Paraguay is UTC-3
  all year. Prefer a weekday morning in Paraguay with the Owner available for
  the following two :20 runs.
- **Readers**: decide on `*_ro` access to `respira_private` in respira-iac
  before Phase 8 (Owner).

# Acceptance criteria of #116

| Criterion | Where it is met |
|---|---|
| An institution does not lose access during the cutover | Phase 4: the comparison blocks any station leaving gold unless accepted, and private readiness requires `respira_private` to cover every gold station; Phase 1 gives the webapp its private credential; ground rule 4 keeps contracted stations in gold until WEB 02/06 read private; Phase 7 checks an institution's panel. |
| Public guards are active before data is removed | Phase 5 (WEB 04, WEB 07) comes before Phase 6 (enforce) and Phase 7 (reconciliation), and WEB 04 is gated on the same check. |
| The first reconciliation ends without private stations in gold | Phase 7: the gate without accepts, the per-table query, and DATA 06/08's dbt tests. |
| Rollback pauses publication and keeps the block; never republishes automatically | [Rollback](#rollback): schedules paused, `ROUTING_MODE` never back to `report`, policies and WEB 04 stay, republication only through an explicit Admin policy. |
