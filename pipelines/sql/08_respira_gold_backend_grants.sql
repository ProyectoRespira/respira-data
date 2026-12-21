-- respira_gold: the public backend credential reads the serving relations
-- the webapp maps, and nothing else in the schema (DATA 08).
--
-- respira_gold also holds the project's internal relations: int_* views
-- (int_station_catalog, int_air_quality_stations, int_station_id_map,
-- int_station_hourly_aqi, int_measurements_hourly, ...) and
-- measurements_silver_wide. They cover every air-quality station, private
-- ones included, and a view runs with its owner's (the pipeline's)
-- privileges, so SELECT on any of them lets the public credential read a
-- private station's metadata and readings, whatever routing does to the
-- serving tables. respira-iac's dbtuser_permissions.sql used to give it
-- exactly that: SELECT on every table in respira_gold plus default privileges
-- (for role dbtuser) that re-granted it on every relation dbt recreated.
--
-- This file, applied by warehouse_bootstrap as the user dbt builds with:
--
-- * removes that default privilege. ALTER DEFAULT PRIVILEGES without FOR ROLE
--   acts on the current user's defaults, the same entry iac set FOR ROLE
--   dbtuser, so new relations are no longer readable by the backend;
-- * revokes everything from the backend on every relation in the schema
--   except the serving ones and station_overrides (whose CRUD grant belongs to
--   04_station_overrides_table.sql);
-- * grants SELECT on the serving relations that exist.
--
-- dbt recreates stations and regions on every run (and the incremental ones on
-- a full refresh), which drops their grants; the grant_backend_select
-- post-hook in dbt_project.yml re-grants SELECT inside the same transaction
-- as the swap, so the backend never sees them unreadable.
-- inference_runs and inference_results are created once by
-- 03_inference_tables.sql and keep the grant given here.
--
-- The serving list must match respira-webapp's gold models (Regions,
-- Stations, StationReadingsGold, RegionReadings, InferenceRuns,
-- InferenceResults; StationOverride is the writable one) and the post-hooks
-- in dbt_project.yml; tests/test_respira_gold_backend_grants.py pins all three.
--
-- Skipped with a notice when the role or the schema does not exist (local and
-- CI databases). Like the other bootstrap files this one contains no percent
-- sign and no curly braces other than the role placeholder: psycopg scans for
-- placeholders and the file is rendered with str.format.

do $$
declare
    serving text[] := array[
        'stations',
        'regions',
        'station_readings_gold',
        'region_readings_gold',
        'inference_runs',
        'inference_results'
    ];
    rel record;
    serving_name text;
begin
    if not exists (select 1 from pg_roles where rolname = '{backend_role}') then
        raise notice
            'Role {backend_role} not found; skipping respira_gold backend grants.';
        return;
    end if;
    if to_regnamespace('respira_gold') is null then
        raise notice
            'Schema respira_gold not found; skipping respira_gold backend grants.';
        return;
    end if;

    grant usage on schema respira_gold to {backend_role};
    revoke create on schema respira_gold from {backend_role};

    alter default privileges in schema respira_gold
        revoke all on tables from {backend_role};
    alter default privileges in schema respira_gold
        revoke all on sequences from {backend_role};

    for rel in
        select c.oid::regclass as relation, c.relkind
        from pg_class c
        join pg_namespace n on n.oid = c.relnamespace
        where n.nspname = 'respira_gold'
          and c.relkind in ('r', 'p', 'v', 'm', 'f', 'S')
          and not (c.relname = any (serving || array['station_overrides']))
    loop
        execute 'revoke all on ' || rel.relation || ' from {backend_role}';
    end loop;

    foreach serving_name in array serving
    loop
        if to_regclass('respira_gold.' || quote_ident(serving_name)) is not null then
            execute 'revoke insert, update, delete, truncate, references, trigger on respira_gold.'
                || quote_ident(serving_name) || ' from {backend_role}';
            execute 'grant select on respira_gold.' || quote_ident(serving_name)
                || ' to {backend_role}';
        end if;
    end loop;
end
$$;

-- Verify the outcome. Revokes only remove what was granted to the role
-- itself, so every role the credential can act as (inherited or through SET
-- ROLE) is checked, PUBLIC and predefined roles included (has_*_privilege
-- counts them). Fails the bootstrap when the backend can read a non-serving
-- relation of respira_gold, or when default privileges of the current user
-- would still grant it new ones.
do $$
declare
    leaked text;
begin
    if not exists (select 1 from pg_roles where rolname = '{backend_role}')
        or to_regnamespace('respira_gold') is null then
        return;
    end if;

    select string_agg(distinct c.relname, ', ')
    into leaked
    from pg_class c
    join pg_namespace n on n.oid = c.relnamespace
    cross join pg_roles r
    where n.nspname = 'respira_gold'
      and pg_has_role(to_regrole('{backend_role}'), r.oid, 'MEMBER')
      and not (c.relname = any (array[
          'stations', 'regions', 'station_readings_gold', 'region_readings_gold',
          'inference_runs', 'inference_results', 'station_overrides'
      ]))
      and (
          (c.relkind in ('r', 'p', 'v', 'm', 'f')
              and (has_table_privilege(r.oid, c.oid, 'SELECT')
                   or has_any_column_privilege(r.oid, c.oid, 'SELECT')))
          or (c.relkind = 'S' and has_sequence_privilege(r.oid, c.oid, 'SELECT, USAGE'))
      );
    if leaked is not null then
        raise exception using
            message = 'Role {backend_role}, or a role it can act as, can read '
                || 'non-serving relations of respira_gold: ' || leaked
                || '. They include private stations; the public backend '
                || 'credential may read only the serving relations.';
    end if;

    if exists (
        select 1
        from pg_default_acl d
        cross join lateral aclexplode(d.defaclacl) a
        where d.defaclnamespace = to_regnamespace('respira_gold')
          and d.defaclrole = (select oid from pg_roles where rolname = current_user)
          and a.grantee = to_regrole('{backend_role}')
    ) or exists (
        select 1
        from pg_default_acl d
        cross join lateral aclexplode(d.defaclacl) a
        where d.defaclnamespace = 0
          and d.defaclrole = (select oid from pg_roles where rolname = current_user)
          and d.defaclobjtype = 'r'
          and a.grantee = to_regrole('{backend_role}')
    ) then
        raise exception using
            message = 'Default privileges of ' || current_user || ' still grant '
                || 'role {backend_role} access to new relations; dbt would '
                || 'expose every relation it rebuilds in respira_gold.';
    end if;
end
$$;
