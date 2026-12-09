{#-
  Models of a project other than respira_gold are named `<project_code>__<name>`
  (dbt model names are global; see macros/project_serving/project_ref.sql), yet
  Django reads every project schema with the same table names. So when such a
  model lands in a schema of its own, the prefix is dropped from the relation:
  respira_private__stations becomes respira_private.stations.

  The prefix is dropped only in the project's own schema (respira_private
  for respira_private__*). It is kept anywhere else:
  - in target.schema, which is what generate_schema_name_for_env does outside
    the prod target: every model shares one schema there, and stripping it
    would collide with respira_gold's relations;
  - in a shared schema such as intermediate, where the project's intermediate
    views live and the bare name could collide with another project's.
  Everything else falls through to dbt's default naming.
-#}
{% macro generate_alias_name(custom_alias_name=none, node=none) -%}
  {%- set fqn = node.fqn if node is not none else [] -%}
  {%- set project_prefix = (fqn[2] ~ '__') if (fqn | length > 3 and fqn[1] == 'projects') else none -%}
  {%- if custom_alias_name is none
        and node.resource_type == 'model'
        and project_prefix is not none
        and node.name.startswith(project_prefix)
        and node.schema == fqn[2]
        and node.schema != target.schema -%}
    {{ node.name[project_prefix | length:] }}
  {%- else -%}
    {{ default__generate_alias_name(custom_alias_name, node) }}
  {%- endif -%}
{%- endmacro %}
