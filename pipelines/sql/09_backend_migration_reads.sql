-- The role respira-webapp runs its Django migrations as (django_migrator in
-- Demo and prod) reads exactly two relations owned by this pipeline:
--
-- * respira_gold.stations, for each station's id, code and name;
-- * respira_control.station_id_registry, the id <-> code registry.
--
-- The webapp's station_code cutover gate (migration
-- 0038_station_code_cutover_gate, api/station_codes.py) reads both before it
-- lets 0039 switch the operational models from station ids to codes. The
-- migrator only owns django_admin; without these grants PostgreSQL skips
-- respira_gold in its search_path and the migration fails with
-- 'relation "stations" does not exist'.
--
-- Nothing else: no other relation of respira_gold (the int_* views cover
-- private stations), of respira_control (policies, routing, catalog) or of
-- respira_private, and no write anywhere in them. The failsafe below checks
-- that outcome for every role the migrator can act as.
--
-- respira_gold.stations is recreated by dbt on every run, which drops its
-- grants; the grant_migration_select post-hook in dbt_project.yml re-grants
-- SELECT in the same transaction as the swap. station_id_registry is created
-- once by 05_respira_control.sql and keeps the grant given here.
--
-- Skipped with a notice when the role does not exist (local and CI databases),
-- and per schema or relation when those are missing. Like the other bootstrap
-- files this one contains no percent sign and no curly braces other than the
-- role placeholder: psycopg scans for placeholders and the file is rendered
-- with str.format.

do $$
begin
    if not exists (select 1 from pg_roles where rolname = '{migration_role}') then
        raise notice
            'Role {migration_role} not found; skipping the webapp migration reads.';
        return;
    end if;

    if to_regnamespace('respira_gold') is not null then
        grant usage on schema respira_gold to {migration_role};
        revoke create on schema respira_gold from {migration_role};
        if to_regclass('respira_gold.stations') is not null then
            revoke insert, update, delete, truncate, references, trigger
                on respira_gold.stations from {migration_role};
            grant select on respira_gold.stations to {migration_role};
        end if;
    end if;

    if to_regnamespace('respira_control') is not null then
        grant usage on schema respira_control to {migration_role};
        revoke create on schema respira_control from {migration_role};
        if to_regclass('respira_control.station_id_registry') is not null then
            revoke insert, update, delete, truncate, references, trigger
                on respira_control.station_id_registry from {migration_role};
            grant select on respira_control.station_id_registry to {migration_role};
        end if;
    end if;
end
$$;

-- Verify the outcome for every role the migrator can act as (inherited or
-- through SET ROLE), PUBLIC and predefined roles included: has_*_privilege
-- counts them. Fails the bootstrap when the migrator can read any other
-- relation of respira_gold, respira_control or respira_private, write any
-- relation there, or create in those schemas.
do $$
declare
    leaked text;
begin
    if not exists (select 1 from pg_roles where rolname = '{migration_role}') then
        return;
    end if;

    select string_agg(distinct n.nspname || '.' || c.relname, ', ')
    into leaked
    from pg_class c
    join pg_namespace n on n.oid = c.relnamespace
    cross join pg_roles r
    where n.nspname in ('respira_gold', 'respira_control', 'respira_private')
      and pg_has_role(to_regrole('{migration_role}'), r.oid, 'MEMBER')
      and not (
          (n.nspname = 'respira_gold' and c.relname = 'stations')
          or (n.nspname = 'respira_control' and c.relname = 'station_id_registry')
      )
      and (
          (c.relkind in ('r', 'p', 'v', 'm', 'f')
              and (has_table_privilege(r.oid, c.oid, 'SELECT')
                   or has_any_column_privilege(r.oid, c.oid, 'SELECT')))
          or (c.relkind = 'S' and has_sequence_privilege(r.oid, c.oid, 'SELECT, USAGE'))
      );
    if leaked is not null then
        raise exception using
            message = 'Role {migration_role}, or a role it can act as, can read '
                || leaked || '. The webapp migrator may read only '
                || 'respira_gold.stations and respira_control.station_id_registry.';
    end if;

    select string_agg(distinct n.nspname || '.' || c.relname, ', ')
    into leaked
    from pg_class c
    join pg_namespace n on n.oid = c.relnamespace
    cross join pg_roles r
    where n.nspname in ('respira_gold', 'respira_control', 'respira_private')
      and pg_has_role(to_regrole('{migration_role}'), r.oid, 'MEMBER')
      and (
          (c.relkind in ('r', 'p', 'v', 'm', 'f')
              and (has_table_privilege(r.oid, c.oid, 'INSERT')
                   or has_table_privilege(r.oid, c.oid, 'UPDATE')
                   or has_table_privilege(r.oid, c.oid, 'DELETE')
                   or has_table_privilege(r.oid, c.oid, 'TRUNCATE')
                   or has_any_column_privilege(r.oid, c.oid, 'INSERT, UPDATE')))
          or (c.relkind = 'S' and has_sequence_privilege(r.oid, c.oid, 'UPDATE'))
      );
    if leaked is not null then
        raise exception using
            message = 'Role {migration_role}, or a role it can act as, can write '
                || leaked || '. The webapp migrator must not write data owned '
                || 'by respira-data.';
    end if;

    select string_agg(distinct n.nspname, ', ')
    into leaked
    from pg_namespace n
    cross join pg_roles r
    where n.nspname in ('respira_gold', 'respira_control', 'respira_private')
      and pg_has_role(to_regrole('{migration_role}'), r.oid, 'MEMBER')
      and has_schema_privilege(r.oid, n.oid, 'CREATE');
    if leaked is not null then
        raise exception using
            message = 'Role {migration_role}, or a role it can act as, can create '
                || 'relations in ' || leaked || '.';
    end if;
end
$$;
