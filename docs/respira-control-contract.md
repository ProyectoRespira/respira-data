# respira_control contract

`respira_control` is the schema this pipeline and the respira-webapp backend
share to manage station identity, publication policy and routing between the
public and private outputs. `respira_private` is the schema the private dbt
output (every air-quality station, public and private) is built into.

respira-data owns the DDL of both. `warehouse_bootstrap` provisions them from
`pipelines/sql/05_respira_control.sql` through
`pipelines.tasks.db.ensure_respira_control`, then creates the
`effective_station_policy` view from `06_respira_control_views.sql`
(`ensure_respira_control_views`) and the pipeline-internal
`station_id_registry_seed` table from `07_station_registry_seed.sql`
(`ensure_station_registry_seed_table`). It runs as the dbt/Prefect user, which
therefore owns every object. The files are safe to re-run: a re-run creates
the objects that are missing, replaces functions and views, and re-applies
the grants. Apart from one constraint, they do **not** alter a table, index
or trigger that already exists, even if a file now defines it differently;
changing one of those needs its own migration step. The exception is
`station_routing_run_applied_only_enforce`: a re-run adds it to an existing
`station_routing_run` when missing (`NOT VALID`, then `VALIDATE`), so a stored
row that breaks it fails the bootstrap. They contain structure only — no station
codes, source codes or policy rows.

respira-webapp only **reflects** these tables. It never creates or alters
them, and its database role has no `CREATE` on either schema.

## Identity

- `station_code` (= `dim_stations.code`) is the canonical natural key.
- `station_id` is the stable numeric id the API has always exposed as
  `stations.id`. New ids come only from `respira_control.station_id_seq`; ids
  are never reused, and registry rows are never deleted.

## Tables and who writes them

| Relation | Written by | Read by |
|---|---|---|
| `station_id_registry` | pipeline | pipeline, backend |
| `station_catalog` | pipeline | pipeline, backend (Admin) |
| `source_publication_policy` | backend (Admin); once, the rollout's initial load | pipeline, backend |
| `station_publication_policy` | backend (Admin) | pipeline, backend |
| `station_publication_policy_audit` | backend (Admin); once, the rollout's initial load; append-only | backend |
| `effective_station_policy` (view, DATA 03) | — | pipeline, backend |
| `station_id_registry_seed` (DATA 02) | pipeline (initial load), one row | pipeline |
| `station_routing_run` | pipeline; `applied_at` set once | pipeline, backend |
| `station_routing` | pipeline, append-only | pipeline, backend |
| `respira_private.*` | dbt (pipeline) | backend private role |

### `station_id_registry`

| column | type | notes |
|---|---|---|
| station_code | varchar(255) | PK |
| station_id | bigint not null | UNIQUE; default `nextval('respira_control.station_id_seq')` |
| first_seen_at | timestamptz not null | default `now()` |
| retired_at | timestamptz null | set when the station leaves the canonical inventory |

Assign ids with `insert ... on conflict (station_code) do nothing` and read
back. The primary key prevents two ids for one code; the unique constraint and
the sequence prevent one id for two codes. A trigger rejects `DELETE` and any
`UPDATE` that changes `station_code` or `station_id`; `retired_at` (and
`first_seen_at`) may change.

### `station_catalog`

| column | type | notes |
|---|---|---|
| station_code | varchar(255) | PK |
| station_id | bigint not null | UNIQUE |
| name | text not null | built as gold `stations.name` |
| source_codes | text[] not null | sorted distinct `dim_data_sources.name` of the station's streams |
| region_code | text null | |
| is_active | boolean not null | canonical status is active |
| refreshed_at | timestamptz not null | |

`(station_code, station_id)` is a foreign key to the registry, so the catalog
can only carry the registry's mapping. Air-quality stations only; no
coordinates.

### `source_publication_policy` and `station_publication_policy`

Same columns, keyed by `source_code varchar(64)` or `station_code
varchar(255)` respectively:

| column | type | notes |
|---|---|---|
| source_code / station_code | varchar(64) / varchar(255) | PK |
| is_public | boolean not null | default `false` |
| publish_from | timestamptz null | required when `is_public` |
| reason | text not null | must not be blank |
| updated_by | varchar(254) not null | actor email; no FK to Django |
| updated_at | timestamptz not null | default `current_timestamp` (= `now()`) |

Constraints (by name — the Django models declare the same names):

- `<table>_publish_from_required`: `CHECK ((NOT is_public OR publish_from IS NOT NULL))`
- `<table>_reason_not_blank`: `CHECK (LENGTH(TRIM(reason)) > 0)`

There is no foreign key from a station policy to the catalog. A **private**
station policy may exist for a code not yet in the catalog, e.g. to keep a
station private before its first reading. A **public** policy for a code
missing from the catalog is treated as a typo: the station routing snapshot
(DATA 04) fails the flow on purpose and names the code, rather than leave the
operator believing a station is published. A source without a row is private.

### `station_publication_policy_audit`

| column | type | notes |
|---|---|---|
| id | bigint | PK, `generated by default as identity` |
| scope | varchar(16) not null | `station_publication_policy_audit_scope_valid`: in (`station`, `source`) |
| target_code | varchar(255) not null | station_code or source_code |
| previous_is_public | boolean null | null when there was no policy |
| previous_publish_from | timestamptz null | |
| new_is_public | boolean null | null when the policy was deleted |
| new_publish_from | timestamptz null | |
| reason | text not null | |
| actor | varchar(254) not null | actor email; no FK to Django |
| changed_at | timestamptz not null | default `current_timestamp` (= `now()`) |

Index `policy_audit_target_idx` on `(scope, target_code, changed_at desc)`.

Triggers reject `UPDATE`, `DELETE` and `TRUNCATE` for every role, the owner
included. **The backend must write the policy change and its audit row in the
same transaction** (`transaction.atomic()`); because both defaults are
transaction timestamps, `updated_at` and `changed_at` then agree.

**The backend must never supply `id`** when inserting an audit row; let the
identity column assign it. The column is `generated by default` (that is the
DDL Django emits), so an explicit id is accepted but does not advance the
sequence. When the sequence later reaches that value, every policy save
fails with a unique violation, and the colliding row cannot be removed,
because the audit is append-only. In Django: never set `pk`/`id` on
`StationPublicationPolicyAudit`, and never pass ids to `bulk_create`.

### `station_routing_run` and `station_routing`

`station_routing_run`:

| column | type | notes |
|---|---|---|
| run_id | text | PK (Prefect flow run id) |
| mode | varchar(16) not null | in (`report`, `enforce`) |
| created_at | timestamptz not null | default `now()` |
| public_count, private_count, default_private_count | integer not null | non-negative |
| applied_at | timestamptz null | set once gold was reconciled to this snapshot; only on `enforce` runs (`station_routing_run_applied_only_enforce`) |

`station_routing`: `run_id text`, `station_code varchar(255)`, `station_id
bigint`, `is_public boolean`, `publish_from timestamptz null`,
`decision_source text` (in `station`, `source`, `default`), `created_at
timestamptz default now()`. PK `(run_id, station_code)`, unique `(run_id,
station_id)`, FK `run_id` → `station_routing_run`, FK `(station_code,
station_id)` → registry, and `publish_from` is required when `is_public`.

`station_routing` rejects `UPDATE`, `DELETE` and `TRUNCATE`.
`station_routing_run` rejects `DELETE` and `TRUNCATE`, and accepts exactly one
`UPDATE`: `applied_at` from null to a value with every other column unchanged,
and only when `mode = 'enforce'`. A `report` run is never applied: the trigger
rejects the update, and the check constraint
`station_routing_run_applied_only_enforce` rejects inserting one already
applied. The bootstrap adds that constraint to an existing table too
(`NOT VALID`, then validated), so a stored row that breaks it fails the
bootstrap.

`applied_at` is set by the gold visibility reconciliation
(`pipelines/tasks/reconciliation.py`, DATA 07), in `ROUTING_MODE=enforce`
only, after the gold build that follows the snapshot succeeded and gold was
verified to hold nothing the snapshot forbids. The most recent applied enforce
run is the baseline the next reconciliation diffs against. A failed or
unverified run stays unapplied. Runs taken by `canonical_measurement_backfill`
or `dbt_build` in enforce mode are never applied.

The project pipeline writes one snapshot per flow run
(`pipelines/tasks/routing.py`, DATA 04) and validates it first. Among other
checks, a **public** `station_publication_policy` row whose code is missing
from `station_catalog` fails the flow on purpose and the error names the code:
it is most likely a typo, and the station the operator meant would stay
unpublished without anyone noticing. A **private** policy for a code not yet
in the catalog is accepted; it takes effect once the station appears.

### `effective_station_policy`

A view (DATA 03) that `warehouse_bootstrap` creates or replaces from
`pipelines/sql/06_respira_control_views.sql`, after the tables it reads: one
row per catalog station with `station_code`, `station_id`, `is_public`,
`publish_from`, `decision_source`. The same file grants the backend `SELECT`
on it.

### `station_id_registry_seed`

Pipeline-internal (DATA 02), created by `warehouse_bootstrap` from
`pipelines/sql/07_station_registry_seed.sql`; the backend gets no privilege on
it. It holds at most one row, written by the one-off
`station_registry_initial_load` flow. The registry sync refuses to assign ids
until that row exists; see `docs/station-id-registry.md`.

## Roles and grants

| Role | Setting (default) | Rights |
|---|---|---|
| pipeline | the dbt/Prefect user | owns `respira_control` and `respira_private` and everything in them |
| backend default | `BACKEND_DB_ROLE` (`backenduser`) | `USAGE` on `respira_control`; `SELECT` on registry, catalog, `effective_station_policy`, routing run and routing; `SELECT, INSERT, UPDATE, DELETE` on both policy tables; `SELECT, INSERT` on the audit plus `USAGE` on its identity sequence. Nothing on `respira_private`, no `CREATE` anywhere, nothing on `station_id_seq`. |
| backend private | `BACKEND_PRIVATE_DB_ROLE` (`backend_private_reader`) | `USAGE` on `respira_private` and `SELECT` on every relation in it, existing and future (default privileges). Nothing on `respira_control`. |
| webapp migrator | `BACKEND_MIGRATION_DB_ROLE` (`django_migrator`) | `USAGE` on `respira_control` and `respira_gold`; `SELECT` on `station_id_registry` and `respira_gold.stations` only, for the webapp's station_code cutover gate (migration 0038). No write, no `CREATE`, nothing on `respira_private`. Applied by `09_backend_migration_reads.sql`, which fails the bootstrap if the role can reach more; `stations` is re-granted by its dbt post-hook. |

How the bootstrap applies them:

- Each role's block revokes everything on the relevant objects and then grants
  exactly the table above, so a privilege granted by hand directly to the role
  is undone on every run.
- A role that does not exist is skipped with a `NOTICE` naming it, so local and
  CI databases bootstrap without the roles.
- The bootstrap fails if:
  - either role is a superuser (no revoke restricts one);
  - either setting names the user running the bootstrap (the revokes would
    strip the pipeline's own privileges);
  - either role is a member of that user, which owns both schemas;
  - either role is a member of the other: the public credential would then
    reach `respira_private`, or the private one `respira_control`;
  - after the grants, the role **or any role it can act as** breaks the
    contract. "Can act as" is every role it is a member of, directly or
    indirectly, whether the membership is inherited or only usable through
    `SET ROLE` (`NOINHERIT`, or PostgreSQL 16 `WITH INHERIT FALSE`). For each
    of those roles the bootstrap checks, with the `has_*_privilege`
    functions (which also count `PUBLIC`, predefined roles such as
    `pg_read_all_data` / `pg_write_all_data`, and superuser):
    - public role: no `USAGE` or `CREATE` on `respira_private`; no `CREATE`
      on `respira_control`; nothing on `station_id_seq`; no `INSERT`,
      `UPDATE`, `DELETE`, `TRUNCATE`, `REFERENCES` or `TRIGGER`, at table or
      column level, on the registry, the catalog or the routing tables;
    - private role: no `USAGE` or `CREATE` on `respira_control`; no `CREATE`
      on `respira_private`; no write of any of those kinds on a relation in
      it, and no `USAGE`/`UPDATE` on a sequence in it.
  It also refuses the same name for both settings.
- Role names must be bare lower-case identifiers; anything else fails before
  any SQL runs: `warehouse_bootstrap` validates both settings before its first
  DDL statement, and `station_overrides` uses the same rule for
  `BACKEND_DB_ROLE`.
- The private role's default privileges cover relations created by the user
  that ran the bootstrap. dbt must build `respira_private` as that same user,
  which is the case today (both use the `REMOTE_PG_*` credentials).

Without `USAGE` on the audit's identity sequence, `INSERT` alone still lets the
identity column draw its value (verified on PostgreSQL 16); the grant is part
of the contract and only allows `nextval`/`currval`, never `setval`.

## How respira-webapp reflects the tables

The models are **unmanaged** (`managed = False`): the pipeline creates and
alters these tables, and the backend role could not run DDL here anyway.
Migrations still record them (a `CreateModel` with `managed: False` writes no
SQL), so the model state stays in the migration graph.

The webapp resolves tables through a fixed `search_path` (`django_admin,
respira_gold, public`); `respira_control` has to be added to it, and `db_table`
stays unqualified. No table name here collides with one in `django_admin` or
`respira_gold`; the webapp's schema-ownership test, which guards that for the
existing schemas, should cover `respira_control` as well.
`respira_private` must **not** be on the default connection's `search_path`; it
is read only through the private credential.

### Backend-written models

These definitions produce, through `manage.py sqlmigrate`, exactly the DDL in
`05_respira_control.sql` for the three tables the backend writes. That was
checked by creating both in one PostgreSQL 16 database and comparing columns,
types, nullability, defaults, identity, constraints and indexes: identical,
including the constraint and index names. The output is the same under Django
5.2.17 and 6.1.2.

```python
from django.contrib.postgres.functions import TransactionNow
from django.db import models
from django.db.models import Q
from django.db.models.functions import Length, Trim
from django.db.models.lookups import GreaterThan


class SourcePublicationPolicy(models.Model):
    source_code = models.CharField(max_length=64, primary_key=True)
    is_public = models.BooleanField(db_default=False)
    publish_from = models.DateTimeField(null=True, blank=True)
    reason = models.TextField()
    updated_by = models.CharField(max_length=254)
    updated_at = models.DateTimeField(db_default=TransactionNow())

    class Meta:
        managed = False
        db_table = "source_publication_policy"
        constraints = [
            models.CheckConstraint(
                condition=Q(is_public=False) | Q(publish_from__isnull=False),
                name="source_publication_policy_publish_from_required",
            ),
            models.CheckConstraint(
                condition=GreaterThan(Length(Trim("reason")), 0),
                name="source_publication_policy_reason_not_blank",
            ),
        ]


class StationPublicationPolicy(models.Model):
    station_code = models.CharField(max_length=255, primary_key=True)
    is_public = models.BooleanField(db_default=False)
    publish_from = models.DateTimeField(null=True, blank=True)
    reason = models.TextField()
    updated_by = models.CharField(max_length=254)
    updated_at = models.DateTimeField(db_default=TransactionNow())

    class Meta:
        managed = False
        db_table = "station_publication_policy"
        constraints = [
            models.CheckConstraint(
                condition=Q(is_public=False) | Q(publish_from__isnull=False),
                name="station_publication_policy_publish_from_required",
            ),
            models.CheckConstraint(
                condition=GreaterThan(Length(Trim("reason")), 0),
                name="station_publication_policy_reason_not_blank",
            ),
        ]


class StationPublicationPolicyAudit(models.Model):
    id = models.BigAutoField(primary_key=True)
    scope = models.CharField(
        max_length=16, choices=[("station", "station"), ("source", "source")]
    )
    target_code = models.CharField(max_length=255)
    previous_is_public = models.BooleanField(null=True)
    previous_publish_from = models.DateTimeField(null=True)
    new_is_public = models.BooleanField(null=True)
    new_publish_from = models.DateTimeField(null=True)
    reason = models.TextField()
    actor = models.CharField(max_length=254)
    changed_at = models.DateTimeField(db_default=TransactionNow())

    class Meta:
        managed = False
        db_table = "station_publication_policy_audit"
        constraints = [
            models.CheckConstraint(
                condition=Q(scope__in=["station", "source"]),
                name="station_publication_policy_audit_scope_valid",
            ),
        ]
        indexes = [
            models.Index(
                fields=["scope", "target_code", "-changed_at"],
                name="policy_audit_target_idx",
            ),
        ]
```

Notes on these definitions:

- `TransactionNow()` compiles to `CURRENT_TIMESTAMP`, PostgreSQL's
  transaction timestamp (the same value as `now()`). Django's `Now()` would
  emit `STATEMENT_TIMESTAMP()` instead, which differs from the DDL and gives
  the policy and its audit row different timestamps within one transaction.
- `db_default` makes Django send `DEFAULT` on insert, so the database values
  above are the ones used. Setting `updated_at` on every update is the
  backend's job; there is no update trigger.
- On an unmanaged model the declared constraints are not created by Django,
  but `full_clean()` / Admin forms still validate them, with the same names
  the database reports on a violation.
- The audit is append-only in the database. The Admin should expose it
  read-only (no change or delete permission); an attempted `UPDATE` or
  `DELETE` raises a database error from the trigger.

What `manage.py sqlmigrate` emits for these models with `managed = True`
(for reference; with `managed = False` it emits nothing):

```sql
CREATE TABLE "source_publication_policy" ("source_code" varchar(64) NOT NULL PRIMARY KEY, "is_public" boolean DEFAULT false NOT NULL, "publish_from" timestamp with time zone NULL, "reason" text NOT NULL, "updated_by" varchar(254) NOT NULL, "updated_at" timestamp with time zone DEFAULT (CURRENT_TIMESTAMP) NOT NULL);
CREATE TABLE "station_publication_policy" ("station_code" varchar(255) NOT NULL PRIMARY KEY, "is_public" boolean DEFAULT false NOT NULL, "publish_from" timestamp with time zone NULL, "reason" text NOT NULL, "updated_by" varchar(254) NOT NULL, "updated_at" timestamp with time zone DEFAULT (CURRENT_TIMESTAMP) NOT NULL);
CREATE TABLE "station_publication_policy_audit" ("id" bigint NOT NULL PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY, "scope" varchar(16) NOT NULL, "target_code" varchar(255) NOT NULL, "previous_is_public" boolean NULL, "previous_publish_from" timestamp with time zone NULL, "new_is_public" boolean NULL, "new_publish_from" timestamp with time zone NULL, "reason" text NOT NULL, "actor" varchar(254) NOT NULL, "changed_at" timestamp with time zone DEFAULT (CURRENT_TIMESTAMP) NOT NULL, CONSTRAINT "station_publication_policy_audit_scope_valid" CHECK ("scope" IN ('station', 'source')));
ALTER TABLE "source_publication_policy" ADD CONSTRAINT "source_publication_policy_publish_from_required" CHECK ((NOT "is_public" OR "publish_from" IS NOT NULL));
ALTER TABLE "source_publication_policy" ADD CONSTRAINT "source_publication_policy_reason_not_blank" CHECK (LENGTH(TRIM("reason")) > 0);
CREATE INDEX "source_publication_policy_source_code_840d5280_like" ON "source_publication_policy" ("source_code" varchar_pattern_ops);
ALTER TABLE "station_publication_policy" ADD CONSTRAINT "station_publication_policy_publish_from_required" CHECK ((NOT "is_public" OR "publish_from" IS NOT NULL));
ALTER TABLE "station_publication_policy" ADD CONSTRAINT "station_publication_policy_reason_not_blank" CHECK (LENGTH(TRIM("reason")) > 0);
CREATE INDEX "station_publication_policy_station_code_985ba7bb_like" ON "station_publication_policy" ("station_code" varchar_pattern_ops);
CREATE INDEX "policy_audit_target_idx" ON "station_publication_policy_audit" ("scope", "target_code", "changed_at" DESC);
```

The `_like` index names carry a hash of the unqualified table and column
names; they stay valid only while `db_table` is unqualified.

### Read-only models

Registry, catalog, routing tables and the view are read-only for the backend;
any write fails on privileges. Reflect them as unmanaged models with:

| Relation | Primary key in Django | Field mapping |
|---|---|---|
| `station_id_registry` | `station_code` (`CharField(max_length=255)`) | `station_id` `BigIntegerField(unique=True)`, `first_seen_at` `DateTimeField`, `retired_at` `DateTimeField(null=True)` |
| `station_catalog` | `station_code` | `station_id` `BigIntegerField(unique=True)`, `name` `TextField`, `source_codes` `ArrayField(TextField())`, `region_code` `TextField(null=True)`, `is_active` `BooleanField`, `refreshed_at` `DateTimeField` |
| `station_routing_run` | `run_id` (`TextField`) | `mode` `CharField(max_length=16)`, `created_at` `DateTimeField`, three `IntegerField` counts, `applied_at` `DateTimeField(null=True)` |
| `station_routing` | composite `(run_id, station_code)` — `CompositePrimaryKey` on Django 5.2+ | `station_id` `BigIntegerField`, `is_public` `BooleanField`, `publish_from` `DateTimeField(null=True)`, `decision_source` `TextField`, `created_at` `DateTimeField` |
| `effective_station_policy` | `station_code` | `station_id` `BigIntegerField`, `is_public` `BooleanField`, `publish_from` `DateTimeField(null=True)`, `decision_source` `TextField` |

## Not provisioned by the bootstrap

- The relations inside `respira_private` (dbt, DATA 05). The bootstrap only
  creates the empty schema and its grants.
- Source policies for the rollout (DATA 09): public `airelibre_airbyte`,
  `fiuna_airbyte`, `mades_open_airbyte` and `respira_airbyte` from an early
  `publish_from`; everything else private by absence of a row. They are
  written once per environment by the manual `source_policy_initial_load`
  flow (`pipelines/tasks/source_policy_load.py`), the only writer of the
  policy tables besides the Admin. It writes each policy and its audit row in
  one transaction exactly as the Admin's `apply_policy_changes` does
  (`scope = 'source'`, previous and new values, reason, actor email, no
  explicit `id`, nothing written for an unchanged policy), and refuses to
  change a policy that already differs unless forced. See
  `docs/routing-cutover-runbook.md`.
- `setval` of `station_id_seq` past the ids the API already exposes, and the
  `station_id_registry_seed` row: both written by the one-off
  `station_registry_initial_load` flow (DATA 02), not by the bootstrap.

## Maintenance

Every guard is a trigger, so the owner can still lift one deliberately with
`ALTER TABLE ... DISABLE TRIGGER` — a visible act rather than a quiet
`DELETE`. Messages are built by concatenation and the SQL file contains no
percent sign at all; see the regression test in
`tests/test_respira_control_provisioning.py`.
