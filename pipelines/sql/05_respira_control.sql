-- respira_control — station identity, publication policy and routing
-- snapshots shared by this pipeline and the respira-webapp backend; plus the
-- empty respira_private schema the private dbt output is built into.
--
-- This pipeline is the DDL owner of both schemas (the bootstrap runs as the
-- dbt/Prefect user, which therefore owns every object below). respira-webapp
-- only reflects these tables: it writes the two policy tables and the audit
-- log through its Admin, and reads the rest. The full contract, including the
-- Django models that must mirror this file and the SQL Django emits for them,
-- is docs/respira-control-contract.md.
--
-- Two roles are interpolated by ensure_respira_control() and validated there
-- before rendering, because PostgreSQL accepts no placeholder for a role name:
--
-- * backend_role (BACKEND_DB_ROLE) is the public backend credential. It
--   administers the policies and appends to the audit log, reads everything
--   else in respira_control, and must never read respira_private.
-- * backend_private_role (BACKEND_PRIVATE_DB_ROLE) only reads respira_private.
--
-- Grants are skipped with a notice when a role does not exist, so a local or
-- CI database bootstraps without them; the notice names the role, so a typo in
-- the setting does not look like a successful run.
--
-- The file contains no station codes, source codes or any other data: it only
-- establishes structure. Policies are loaded during rollout, not here.
--
-- Like 04_station_overrides_table.sql, this file deliberately contains no
-- percent sign anywhere, comments included. psycopg scans the text it is
-- handed for its own placeholders and rejects the statement before the server
-- sees it, and that scan does not skip comments. Exceptions and notices
-- therefore build their message by concatenation instead of using the
-- substitution form. The file is also rendered with str.format, so it carries
-- no curly braces other than the two role placeholders. Every statement is
-- fully qualified and safe to re-run. What a re-run does: it creates the
-- objects that are missing, replaces the functions and views, and re-applies
-- the grants of the role blocks at the end. A table, index or trigger that
-- already exists is left exactly as it is, even if this file now defines it
-- differently, so changing one of them needs its own migration step.

create schema if not exists respira_control;
create schema if not exists respira_private;

-- New schemas grant nothing to PUBLIC; these revokes only make that explicit
-- and undo a manual grant if one was ever made. Access to either schema is
-- exactly what the role blocks at the end of this file grant.
revoke all on schema respira_control from public;
revoke all on schema respira_private from public;

comment on schema respira_control is
'Station identity, publication policy and routing snapshots. DDL owned by respira-data (warehouse_bootstrap); policies and their audit log are written by the respira-webapp backend.';
comment on schema respira_private is
'dbt output with every air-quality station, public and private. Readable only by the backend private role; never by the public backend credential.';

-- ---------------------------------------------------------------------------
-- Station identity
-- ---------------------------------------------------------------------------

-- The only source of new station ids. Deliberately not OWNED BY a column: it
-- is the identity space itself, not an implementation detail of one table,
-- and the initial load moves it past the ids the API already exposes.
create sequence if not exists respira_control.station_id_seq as bigint;

comment on sequence respira_control.station_id_seq is
'Source of new station_id values for station_id_registry. Never reset: ids are never reused.';

create table if not exists respira_control.station_id_registry (
    station_code varchar(255) not null,
    station_id bigint not null
        default nextval('respira_control.station_id_seq'),
    first_seen_at timestamptz not null default now(),
    retired_at timestamptz null,
    constraint station_id_registry_pkey primary key (station_code),
    constraint station_id_registry_station_id_key unique (station_id),
    -- Redundant as a uniqueness rule (station_code alone is the key) but
    -- required as the target of the composite foreign keys below, which is
    -- how the catalog and the routing snapshots are held to the registry's
    -- code-to-id mapping instead of merely to its codes.
    constraint station_id_registry_code_id_key unique (station_code, station_id)
);

comment on table respira_control.station_id_registry is
'Permanent station_code to station_id mapping. Written only by the pipeline. Rows are never deleted and ids never reused; a station that leaves the inventory gets retired_at.';
comment on column respira_control.station_id_registry.station_code is
'dim_stations.code; the canonical natural key.';
comment on column respira_control.station_id_registry.station_id is
'Stable numeric id, exposed by the API as stations.id. Assigned from station_id_seq.';
comment on column respira_control.station_id_registry.first_seen_at is
'When the pipeline first assigned an id to this station_code.';
comment on column respira_control.station_id_registry.retired_at is
'When the station left the canonical inventory; null while it is part of it. The id stays reserved.';

-- Rows are permanent and the mapping is fixed: retired_at (and first_seen_at)
-- may change, station_code and station_id may not, and nothing is deleted.
-- The foreign keys below already protect rows that are referenced; this
-- covers the ones that are not yet, such as a station retired before it ever
-- reached a routing snapshot.
create or replace function respira_control.guard_station_id_registry()
returns trigger
language plpgsql
as $$
begin
    if tg_op = 'DELETE' then
        raise exception using
            message = 'respira_control.station_id_registry rows are permanent: '
                || 'set retired_at instead of deleting station_code '
                || old.station_code || '.';
    end if;
    if new.station_code is distinct from old.station_code
        or new.station_id is distinct from old.station_id then
        raise exception using
            message = 'respira_control.station_id_registry mappings are permanent: '
                || 'station_code and station_id cannot change.';
    end if;
    return new;
end
$$;

do $$
begin
    if not exists (
        select 1
        from pg_trigger
        where tgname = 'station_id_registry_guard'
          and tgrelid = 'respira_control.station_id_registry'::regclass
    ) then
        create trigger station_id_registry_guard
            before update or delete on respira_control.station_id_registry
            for each row execute function respira_control.guard_station_id_registry();
    end if;
end
$$;

-- No coordinates: the backend does not need them and they are sensitive for
-- private stations.
create table if not exists respira_control.station_catalog (
    station_code varchar(255) not null,
    station_id bigint not null,
    name text not null,
    source_codes text[] not null,
    region_code text null,
    is_active boolean not null,
    refreshed_at timestamptz not null,
    constraint station_catalog_pkey primary key (station_code),
    constraint station_catalog_station_id_key unique (station_id),
    constraint station_catalog_registry_fkey
        foreign key (station_code, station_id)
        references respira_control.station_id_registry (station_code, station_id)
);

comment on table respira_control.station_catalog is
'Current air-quality station inventory (weather stations excluded), refreshed by the pipeline. Read by the backend Admin to administer policies; written only by the pipeline.';
comment on column respira_control.station_catalog.station_code is
'dim_stations.code.';
comment on column respira_control.station_catalog.station_id is
'Equals station_id_registry.station_id for the same station_code (enforced by foreign key).';
comment on column respira_control.station_catalog.name is
'Display name, built the same way as gold stations.name.';
comment on column respira_control.station_catalog.source_codes is
'Sorted distinct dim_data_sources.name of the station''s streams. Source policies are matched against these.';
comment on column respira_control.station_catalog.region_code is
'Region of the station, when known.';
comment on column respira_control.station_catalog.is_active is
'True when the canonical station status is active.';
comment on column respira_control.station_catalog.refreshed_at is
'When the pipeline last rebuilt this row.';

-- ---------------------------------------------------------------------------
-- Publication policies (written by the backend Admin)
-- ---------------------------------------------------------------------------
--
-- These three tables are the ones the backend writes, so their definition
-- mirrors what Django's schema editor emits for the models described in
-- docs/respira-control-contract.md (derived from `manage.py sqlmigrate`, not
-- by hand): same column types and nullability, same database defaults, same
-- constraint and index names, including the varchar_pattern_ops index Django
-- adds for a varchar primary key. Django never runs this DDL (the models are
-- unmanaged and the backend has no CREATE here), but keeping the two
-- identical means Django's validation of the named constraints matches what
-- the database enforces.
--
-- The timestamp defaults are spelled current_timestamp because that is what
-- Django emits for the TransactionNow() db_default; it is the SQL-standard
-- spelling of now() and evaluates to the same transaction timestamp, so a
-- policy and the audit row written with it in one transaction agree.
--
-- Actor and reason are plain text with no foreign key to Django tables: the
-- audit must outlive the accounts it names, and this schema must not depend
-- on the backend's schema.

create table if not exists respira_control.source_publication_policy (
    source_code varchar(64) not null primary key,
    is_public boolean default false not null,
    publish_from timestamptz null,
    reason text not null,
    updated_by varchar(254) not null,
    updated_at timestamptz default current_timestamp not null,
    constraint source_publication_policy_publish_from_required
        check ((not is_public or publish_from is not null)),
    constraint source_publication_policy_reason_not_blank
        check (length(trim(reason)) > 0)
);

create index if not exists source_publication_policy_source_code_840d5280_like
    on respira_control.source_publication_policy (source_code varchar_pattern_ops);

comment on table respira_control.source_publication_policy is
'Publication policy per data source, administered in the respira-webapp Admin. A source without a row is private.';
comment on column respira_control.source_publication_policy.source_code is
'dim_data_sources.name the policy applies to.';
comment on column respira_control.source_publication_policy.is_public is
'Whether stations fed only by public sources are published. Defaults to private.';
comment on column respira_control.source_publication_policy.publish_from is
'First instant whose data may be published. Required when is_public.';
comment on column respira_control.source_publication_policy.reason is
'Why the policy was set. Required and non-blank.';
comment on column respira_control.source_publication_policy.updated_by is
'Email of the backend user who last changed the policy. No foreign key to Django tables.';
comment on column respira_control.source_publication_policy.updated_at is
'When the policy was last changed.';

create table if not exists respira_control.station_publication_policy (
    station_code varchar(255) not null primary key,
    is_public boolean default false not null,
    publish_from timestamptz null,
    reason text not null,
    updated_by varchar(254) not null,
    updated_at timestamptz default current_timestamp not null,
    constraint station_publication_policy_publish_from_required
        check ((not is_public or publish_from is not null)),
    constraint station_publication_policy_reason_not_blank
        check (length(trim(reason)) > 0)
);

create index if not exists station_publication_policy_station_code_985ba7bb_like
    on respira_control.station_publication_policy (station_code varchar_pattern_ops);

comment on table respira_control.station_publication_policy is
'Explicit publication policy per station, administered in the respira-webapp Admin. Overrides the source policies. No foreign key to the catalog: a private policy may exist for a code not yet in the catalog, but a public policy for a code missing from the catalog makes the station routing snapshot fail the flow on purpose, so a mistyped code cannot leave the operator believing a station is published.';
comment on column respira_control.station_publication_policy.station_code is
'dim_stations.code the policy applies to.';
comment on column respira_control.station_publication_policy.is_public is
'Whether the station is published. Defaults to private.';
comment on column respira_control.station_publication_policy.publish_from is
'First instant whose data may be published. Required when is_public.';
comment on column respira_control.station_publication_policy.reason is
'Why the policy was set. Required and non-blank.';
comment on column respira_control.station_publication_policy.updated_by is
'Email of the backend user who last changed the policy. No foreign key to Django tables.';
comment on column respira_control.station_publication_policy.updated_at is
'When the policy was last changed.';

create table if not exists respira_control.station_publication_policy_audit (
    id bigint not null primary key generated by default as identity,
    scope varchar(16) not null,
    target_code varchar(255) not null,
    previous_is_public boolean null,
    previous_publish_from timestamptz null,
    new_is_public boolean null,
    new_publish_from timestamptz null,
    reason text not null,
    actor varchar(254) not null,
    changed_at timestamptz default current_timestamp not null,
    constraint station_publication_policy_audit_scope_valid
        check (scope in ('station', 'source'))
);

create index if not exists policy_audit_target_idx
    on respira_control.station_publication_policy_audit
        (scope, target_code, changed_at desc);

comment on table respira_control.station_publication_policy_audit is
'Append-only history of every station and source policy change. The backend writes it in the same transaction as the policy; a trigger rejects UPDATE, DELETE and TRUNCATE for every role, the owner included.';
comment on column respira_control.station_publication_policy_audit.scope is
'station or source: which policy table target_code refers to.';
comment on column respira_control.station_publication_policy_audit.target_code is
'station_code or source_code of the changed policy.';
comment on column respira_control.station_publication_policy_audit.previous_is_public is
'is_public before the change; null when there was no policy.';
comment on column respira_control.station_publication_policy_audit.previous_publish_from is
'publish_from before the change.';
comment on column respira_control.station_publication_policy_audit.new_is_public is
'is_public after the change; null when the policy was deleted.';
comment on column respira_control.station_publication_policy_audit.new_publish_from is
'publish_from after the change.';
comment on column respira_control.station_publication_policy_audit.reason is
'Reason given for the change.';
comment on column respira_control.station_publication_policy_audit.actor is
'Email of the backend user who made the change. No foreign key to Django tables.';
comment on column respira_control.station_publication_policy_audit.changed_at is
'When the change was recorded.';

-- Shared by every append-only table. Immutability is enforced here rather
-- than only through grants: grants do not bind the owner, and an audit log or
-- a published snapshot that its owner can quietly rewrite proves nothing.
-- TRUNCATE is covered by a statement-level trigger because it bypasses row
-- triggers. Maintenance that truly must remove rows has to disable the
-- trigger explicitly, which is a deliberate, visible act.
create or replace function respira_control.reject_append_only_change()
returns trigger
language plpgsql
as $$
begin
    raise exception using
        message = tg_table_schema || '.' || tg_table_name
            || ' is append-only: ' || tg_op || ' is not allowed.';
end
$$;

do $$
begin
    if not exists (
        select 1
        from pg_trigger
        where tgname = 'station_publication_policy_audit_append_only'
          and tgrelid = 'respira_control.station_publication_policy_audit'::regclass
    ) then
        create trigger station_publication_policy_audit_append_only
            before update or delete on respira_control.station_publication_policy_audit
            for each row execute function respira_control.reject_append_only_change();
    end if;
    if not exists (
        select 1
        from pg_trigger
        where tgname = 'station_publication_policy_audit_no_truncate'
          and tgrelid = 'respira_control.station_publication_policy_audit'::regclass
    ) then
        create trigger station_publication_policy_audit_no_truncate
            before truncate on respira_control.station_publication_policy_audit
            for each statement execute function respira_control.reject_append_only_change();
    end if;
end
$$;

-- ---------------------------------------------------------------------------
-- Routing snapshots (written by the pipeline)
-- ---------------------------------------------------------------------------

create table if not exists respira_control.station_routing_run (
    run_id text not null,
    mode varchar(16) not null,
    created_at timestamptz not null default now(),
    public_count integer not null,
    private_count integer not null,
    default_private_count integer not null,
    applied_at timestamptz null,
    constraint station_routing_run_pkey primary key (run_id),
    constraint station_routing_run_mode_valid
        check (mode in ('report', 'enforce')),
    constraint station_routing_run_counts_non_negative
        check (public_count >= 0 and private_count >= 0 and default_private_count >= 0)
);

create index if not exists station_routing_run_created_at_idx
    on respira_control.station_routing_run (created_at desc);

-- A report run is a snapshot only: gold is never reconciled to it, so it can
-- never be recorded as applied. Added here rather than inside create table so
-- a table created before this rule existed gets it too. It is added NOT VALID
-- and then validated, so a stored row that breaks the rule fails the
-- bootstrap instead of being silently grandfathered. Covers INSERT and
-- UPDATE; the guard trigger below rejects the update with a clearer message.
do $$
begin
    if not exists (
        select 1
        from pg_constraint
        where conname = 'station_routing_run_applied_only_enforce'
          and conrelid = 'respira_control.station_routing_run'::regclass
    ) then
        alter table respira_control.station_routing_run
            add constraint station_routing_run_applied_only_enforce
            check (applied_at is null or mode = 'enforce') not valid;
    end if;
    alter table respira_control.station_routing_run
        validate constraint station_routing_run_applied_only_enforce;
end
$$;

comment on table respira_control.station_routing_run is
'One row per routing snapshot taken by the pipeline. Immutable except applied_at, which may be set once.';
comment on column respira_control.station_routing_run.run_id is
'Prefect flow run id that took the snapshot.';
comment on column respira_control.station_routing_run.mode is
'report: snapshot only. enforce: gold is reconciled to it.';
comment on column respira_control.station_routing_run.created_at is
'When the snapshot was taken.';
comment on column respira_control.station_routing_run.public_count is
'Stations routed as public in this snapshot.';
comment on column respira_control.station_routing_run.private_count is
'Stations routed as private in this snapshot, whatever the reason.';
comment on column respira_control.station_routing_run.default_private_count is
'Of private_count, stations private only by default (no policy made them public).';
comment on column respira_control.station_routing_run.applied_at is
'When gold was reconciled to this snapshot; null until then. Set once, never cleared or changed, and only on enforce runs.';

create table if not exists respira_control.station_routing (
    run_id text not null,
    station_code varchar(255) not null,
    station_id bigint not null,
    is_public boolean not null,
    publish_from timestamptz null,
    decision_source text not null,
    created_at timestamptz not null default now(),
    constraint station_routing_pkey primary key (run_id, station_code),
    constraint station_routing_run_station_id_key unique (run_id, station_id),
    constraint station_routing_run_fkey
        foreign key (run_id)
        references respira_control.station_routing_run (run_id),
    constraint station_routing_registry_fkey
        foreign key (station_code, station_id)
        references respira_control.station_id_registry (station_code, station_id),
    constraint station_routing_decision_source_valid
        check (decision_source in ('station', 'source', 'default')),
    -- The same invariant the policies carry: a public decision always has a
    -- date to publish from. Failing here keeps a faulty policy resolution from
    -- ever reaching a snapshot that gold is reconciled to.
    constraint station_routing_publish_from_required
        check ((not is_public or publish_from is not null))
);

comment on table respira_control.station_routing is
'Per-station decision of a routing snapshot, as effective_station_policy resolved it. Append-only.';
comment on column respira_control.station_routing.run_id is
'station_routing_run this decision belongs to.';
comment on column respira_control.station_routing.station_code is
'dim_stations.code.';
comment on column respira_control.station_routing.station_id is
'station_id_registry.station_id for station_code (enforced by foreign key).';
comment on column respira_control.station_routing.is_public is
'Whether the station is published under this snapshot.';
comment on column respira_control.station_routing.publish_from is
'First instant published when is_public; consumers apply it.';
comment on column respira_control.station_routing.decision_source is
'station, source or default: which rule decided.';
comment on column respira_control.station_routing.created_at is
'When the row was written.';

do $$
begin
    if not exists (
        select 1
        from pg_trigger
        where tgname = 'station_routing_append_only'
          and tgrelid = 'respira_control.station_routing'::regclass
    ) then
        create trigger station_routing_append_only
            before update or delete on respira_control.station_routing
            for each row execute function respira_control.reject_append_only_change();
    end if;
    if not exists (
        select 1
        from pg_trigger
        where tgname = 'station_routing_no_truncate'
          and tgrelid = 'respira_control.station_routing'::regclass
    ) then
        create trigger station_routing_no_truncate
            before truncate on respira_control.station_routing
            for each statement execute function respira_control.reject_append_only_change();
    end if;
end
$$;

-- A run is immutable except for one transition: applied_at from null to a
-- value, recorded once gold was reconciled to the snapshot, and only for an
-- enforce run. This trigger guards UPDATE and DELETE; inserting a report run
-- that is already applied is rejected by the check constraint above. Comparing the
-- rows as jsonb minus applied_at keeps the guard correct if a column is ever
-- added, instead of silently letting the new column change.
create or replace function respira_control.guard_station_routing_run()
returns trigger
language plpgsql
as $$
begin
    if tg_op = 'DELETE' then
        raise exception using
            message = 'respira_control.station_routing_run is append-only: '
                || 'DELETE is not allowed.';
    end if;
    if old.applied_at is not null then
        raise exception using
            message = 'respira_control.station_routing_run ' || old.run_id
                || ' was already applied; it cannot change.';
    end if;
    if new.applied_at is null then
        raise exception using
            message = 'respira_control.station_routing_run ' || old.run_id
                || ': the only allowed change is setting applied_at.';
    end if;
    if old.mode is distinct from 'enforce' then
        raise exception using
            message = 'respira_control.station_routing_run ' || old.run_id
                || ' is a report run; gold is never reconciled to it, so it '
                || 'cannot be applied.';
    end if;
    if (to_jsonb(new) - 'applied_at') is distinct from (to_jsonb(old) - 'applied_at') then
        raise exception using
            message = 'respira_control.station_routing_run ' || old.run_id
                || ': only applied_at may change.';
    end if;
    return new;
end
$$;

do $$
begin
    if not exists (
        select 1
        from pg_trigger
        where tgname = 'station_routing_run_guard'
          and tgrelid = 'respira_control.station_routing_run'::regclass
    ) then
        create trigger station_routing_run_guard
            before update or delete on respira_control.station_routing_run
            for each row execute function respira_control.guard_station_routing_run();
    end if;
    if not exists (
        select 1
        from pg_trigger
        where tgname = 'station_routing_run_no_truncate'
          and tgrelid = 'respira_control.station_routing_run'::regclass
    ) then
        create trigger station_routing_run_no_truncate
            before truncate on respira_control.station_routing_run
            for each statement execute function respira_control.reject_append_only_change();
    end if;
end
$$;

-- ---------------------------------------------------------------------------
-- Roles
-- ---------------------------------------------------------------------------
--
-- Each block revokes everything first and then grants exactly the contract,
-- inside the bootstrap's single transaction, so a privilege once granted by
-- hand directly to the role is undone on every run. Revokes cannot undo what
-- a role inherits from another role, or superuser; the checks before and
-- after the blocks fail the bootstrap in those cases instead.

-- The two credentials must stay apart from each other and from the user
-- running this bootstrap, which owns both schemas. These checks run before
-- the grants and give a specific message for the common mistakes; the outcome
-- check at the end of the file is the complete rule.
--
-- * Neither may be a superuser: no revoke restricts a superuser.
-- * Neither may be the bootstrap user. The role blocks below revoke
--   everything from them, which would strip the pipeline's own privileges.
-- * Neither may be a member of the bootstrap user, in any form (inherited or
--   only through SET ROLE): the public credential could act as the owner of
--   respira_private, the private one could write.
-- * Neither may be a member of the other.
--
-- Role names go through to_regrole, which is null for a role that does not
-- exist; pg_has_role is strict, so a missing role makes the test null instead
-- of raising, and local or CI databases without the roles still bootstrap.
do $$
declare
    superusers text;
begin
    select string_agg(rolname::text, ', ')
    into superusers
    from pg_roles
    where rolname in ('{backend_role}', '{backend_private_role}')
      and rolsuper;
    if superusers is not null then
        raise exception using
            message = 'Backend role ' || superusers || ' is a superuser. No '
                || 'grant or revoke restricts a superuser, so it would read '
                || 'and write every schema. Use a plain login role.';
    end if;
    if '{backend_role}' = current_user or '{backend_private_role}' = current_user then
        raise exception using
            message = 'BACKEND_DB_ROLE and BACKEND_PRIVATE_DB_ROLE must not name '
                || 'the user running the bootstrap (' || current_user || '): '
                || 'revoking their privileges would strip the pipeline''s own.';
    end if;
    if pg_has_role(to_regrole('{backend_role}'), current_user, 'MEMBER') then
        raise exception using
            message = 'Role {backend_role} is a member of ' || current_user
                || ', which owns respira_private: the public backend credential '
                || 'would read private stations.';
    end if;
    if pg_has_role(to_regrole('{backend_private_role}'), current_user, 'MEMBER') then
        raise exception using
            message = 'Role {backend_private_role} is a member of ' || current_user
                || ', which owns respira_control and respira_private: the private '
                || 'backend credential would be able to write.';
    end if;
    if pg_has_role(to_regrole('{backend_role}'), to_regrole('{backend_private_role}'), 'MEMBER')
        or pg_has_role(to_regrole('{backend_private_role}'), to_regrole('{backend_role}'), 'MEMBER')
    then
        raise exception using
            message = 'Roles {backend_role} and {backend_private_role} must not be '
                || 'members of each other: the public backend credential would '
                || 'reach respira_private, or the private one respira_control.';
    end if;
end
$$;

-- Public backend credential: administers the policies and appends to the
-- audit log; reads the registry, the catalog and the routing snapshots but
-- cannot modify them; has nothing on respira_private.
--
-- USAGE on the audit's identity sequence is part of the contract. INSERT on
-- the table already lets the identity column draw its value; the extra grant
-- only allows nextval and currval on it, never setval.
--
-- effective_station_policy is created separately (DATA 03). It is granted
-- here only when it already exists, so a later bootstrap run converges; the
-- code that creates the view must grant it as well.
do $$
begin
    if exists (select 1 from pg_roles where rolname = '{backend_role}') then
        grant usage on schema respira_control to {backend_role};
        revoke create on schema respira_control from {backend_role};

        revoke all on respira_control.station_id_registry from {backend_role};
        revoke all on respira_control.station_catalog from {backend_role};
        revoke all on respira_control.station_routing_run from {backend_role};
        revoke all on respira_control.station_routing from {backend_role};
        revoke all on respira_control.source_publication_policy from {backend_role};
        revoke all on respira_control.station_publication_policy from {backend_role};
        revoke all on respira_control.station_publication_policy_audit from {backend_role};
        revoke all on sequence respira_control.station_id_seq from {backend_role};

        grant select on respira_control.station_id_registry to {backend_role};
        grant select on respira_control.station_catalog to {backend_role};
        grant select on respira_control.station_routing_run to {backend_role};
        grant select on respira_control.station_routing to {backend_role};
        grant select, insert, update, delete
            on respira_control.source_publication_policy to {backend_role};
        grant select, insert, update, delete
            on respira_control.station_publication_policy to {backend_role};
        grant select, insert
            on respira_control.station_publication_policy_audit to {backend_role};
        grant usage
            on sequence respira_control.station_publication_policy_audit_id_seq
            to {backend_role};

        if to_regclass('respira_control.effective_station_policy') is not null then
            revoke all on respira_control.effective_station_policy from {backend_role};
            grant select on respira_control.effective_station_policy to {backend_role};
        end if;

        -- Default privileges only bind objects created by the current user,
        -- which is the user dbt builds respira_private with (see below).
        revoke all on schema respira_private from {backend_role};
        revoke all on all tables in schema respira_private from {backend_role};
        alter default privileges in schema respira_private
            revoke all on tables from {backend_role};
    else
        raise notice
            'Role {backend_role} not found; skipping respira_control grants.';
    end if;
end
$$;

-- Private backend credential: SELECT on respira_private, nothing else. dbt
-- rebuilds those relations on every run, so existing ones are granted now and
-- future ones through default privileges. ALTER DEFAULT PRIVILEGES without
-- FOR ROLE applies to objects created by the current user, which is why this
-- bootstrap must run as the same user dbt builds respira_private with.
do $$
begin
    if exists (select 1 from pg_roles where rolname = '{backend_private_role}') then
        revoke all on schema respira_private from {backend_private_role};
        revoke all on all tables in schema respira_private from {backend_private_role};
        grant usage on schema respira_private to {backend_private_role};
        grant select on all tables in schema respira_private to {backend_private_role};
        alter default privileges in schema respira_private
            grant select on tables to {backend_private_role};

        revoke all on schema respira_control from {backend_private_role};
        revoke all on all tables in schema respira_control from {backend_private_role};
        revoke all on all sequences in schema respira_control from {backend_private_role};
        alter default privileges in schema respira_control
            revoke all on tables from {backend_private_role};
    else
        raise notice
            'Role {backend_private_role} not found; skipping respira_private grants.';
    end if;
end
$$;

-- Verify the outcome, not only the statements. Revokes only remove what was
-- granted to the role itself; they cannot remove what it reaches through
-- another role. So every role each credential can act as is checked: the
-- role itself and every role it is a member of, directly or indirectly,
-- whether that membership is inherited or usable only through SET ROLE
-- (pg_has_role MEMBER counts both). has_*_privilege on each of those roles
-- also counts PUBLIC grants, predefined roles such as pg_read_all_data and
-- pg_write_all_data, and superuser. Any hit fails the bootstrap.
--
-- Public backend credential: no access at all to respira_private, no CREATE
-- on respira_control, nothing on station_id_seq, and no write of any kind
-- (table or column level, including REFERENCES and TRIGGER) on the registry,
-- the catalog or the routing snapshots.
--
-- Private backend credential: nothing on respira_control, no CREATE on
-- respira_private, no write of any kind on a relation in it, and nothing on
-- a sequence in it. It may only read.
do $$
begin
    if exists (
        select 1
        from pg_roles r
        where pg_has_role(to_regrole('{backend_role}'), r.oid, 'MEMBER')
          and (
              has_schema_privilege(r.oid, 'respira_private', 'USAGE, CREATE')
              or has_schema_privilege(r.oid, 'respira_control', 'CREATE')
              or has_sequence_privilege(
                  r.oid, 'respira_control.station_id_seq', 'USAGE, SELECT, UPDATE'
              )
              or exists (
                  select 1
                  from unnest(array[
                      'respira_control.station_id_registry'::regclass,
                      'respira_control.station_catalog'::regclass,
                      'respira_control.station_routing_run'::regclass,
                      'respira_control.station_routing'::regclass
                  ]) as t(rel)
                  where has_table_privilege(
                          r.oid, t.rel,
                          'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER'
                      )
                     or has_any_column_privilege(
                          r.oid, t.rel, 'INSERT, UPDATE, REFERENCES'
                      )
              )
          )
    ) then
        raise exception using
            message = 'Role {backend_role}, or a role it can act as (inherited or '
                || 'through SET ROLE), can reach respira_private or write the '
                || 'registry, catalog, routing snapshots or station_id_seq: the '
                || 'public backend credential must not.';
    end if;

    if exists (
        select 1
        from pg_roles r
        where pg_has_role(to_regrole('{backend_private_role}'), r.oid, 'MEMBER')
          and (
              has_schema_privilege(r.oid, 'respira_control', 'USAGE, CREATE')
              or has_schema_privilege(r.oid, 'respira_private', 'CREATE')
              or exists (
                  select 1
                  from pg_class c
                  join pg_namespace n on n.oid = c.relnamespace
                  where n.nspname = 'respira_private'
                    and (
                        (
                            c.relkind in ('r', 'p', 'v', 'm', 'f')
                            and (
                                has_table_privilege(
                                    r.oid, c.oid,
                                    'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER'
                                )
                                or has_any_column_privilege(
                                    r.oid, c.oid, 'INSERT, UPDATE, REFERENCES'
                                )
                            )
                        )
                        or (
                            c.relkind = 'S'
                            and has_sequence_privilege(r.oid, c.oid, 'USAGE, UPDATE')
                        )
                    )
              )
          )
    ) then
        raise exception using
            message = 'Role {backend_private_role}, or a role it can act as '
                || '(inherited or through SET ROLE), can do more than read '
                || 'respira_private: the private backend credential must only read.';
    end if;
end
$$;
