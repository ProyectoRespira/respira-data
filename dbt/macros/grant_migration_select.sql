{#-
  Post-hook of respira_gold.stations (dbt_project.yml): SELECT for the role
  respira-webapp runs its Django migrations as, on the relation just built.

  The webapp's station_code cutover gate (migration 0038) reads each
  station's id, code and name from this table as that role. dbt's table
  materialization swaps in a new relation, which drops the old grants, so the
  grant is repeated here in the same transaction as the swap.
  warehouse_bootstrap (pipelines/sql/09_backend_migration_reads.sql) grants
  the schema USAGE and checks the role can read nothing else.

  The role is BACKEND_MIGRATION_DB_ROLE (default django_migrator). Skipped
  when the role does not exist, so local and CI builds need no such role.
-#}
{% macro grant_migration_select() -%}
  {%- set role = env_var('BACKEND_MIGRATION_DB_ROLE', 'django_migrator') | trim -%}
  {%- if not modules.re.fullmatch('[a-z_][a-z0-9_]{0,62}', role) -%}
    {{- exceptions.raise_compiler_error('BACKEND_MIGRATION_DB_ROLE must be a bare lower-case SQL identifier.') -}}
  {%- endif -%}
do $$
begin
  if exists (select 1 from pg_roles where rolname = '{{ role }}') then
    grant select on {{ this }} to {{ role }};
  end if;
end
$$
{%- endmacro %}
