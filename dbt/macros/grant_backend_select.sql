{#-
  Post-hook of the respira_gold serving models (dbt_project.yml): SELECT for
  the public backend role on the relation just built.

  The backend may read only the serving relations of respira_gold
  (pipelines/sql/08_respira_gold_backend_grants.sql); default privileges no
  longer grant it every new relation. dbt's table materialization builds a new
  relation and swaps it in, which drops the old grants, and runs post-hooks in
  the same transaction as the swap, so the backend never sees the table
  unreadable.

  The role is BACKEND_DB_ROLE, the same setting warehouse_bootstrap grants to
  (default backenduser). Skipped when the role does not exist, so local and CI
  builds need no backend role.
-#}
{% macro grant_backend_select() -%}
  {%- set role = env_var('BACKEND_DB_ROLE', 'backenduser') | trim -%}
  {%- if not modules.re.fullmatch('[a-z_][a-z0-9_]{0,62}', role) -%}
    {{- exceptions.raise_compiler_error('BACKEND_DB_ROLE must be a bare lower-case SQL identifier.') -}}
  {%- endif -%}
do $$
begin
  if exists (select 1 from pg_roles where rolname = '{{ role }}') then
    grant select on {{ this }} to {{ role }};
  end if;
end
$$
{%- endmacro %}
