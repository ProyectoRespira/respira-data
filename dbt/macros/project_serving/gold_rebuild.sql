{#-
  Targeted rebuild windows for respira_gold's incremental tables (DATA 07).

  The incremental models only recompute their last two days. When station
  visibility changes, older history has to change too, without a full refresh:

  * a station made private: its rows are deleted by the reconciliation step
    (pipelines/tasks/reconciliation.py), and the regions it fed must be
    recomputed without it for the dates it had data;
  * a station made public (or given an earlier publish_from): its readings are
    backfilled from publish_from, and its region recomputed with it.

  The reconciliation step passes those windows as the `gold_rebuild` var:

    {"stations": [[station_id, "from"]], "regions": [[region_id, "from", "to"]]}

  station_readings_gold recomputes each listed station from `from`;
  region_readings_gold deletes and recomputes each listed region between `from`
  and `to`; station_inference_features recomputes both. Enforce mode only: in
  report mode the var is ignored and the models render their usual SQL.
  Values are validated because they are interpolated into SQL.
-#}

{% macro gold_rebuild_windows() -%}
  {%- set empty = {'stations': [], 'regions': []} -%}
  {%- set raw = var('gold_rebuild', none) -%}
  {%- if not raw or not gold_routing_enforced() -%}
    {{ return(empty) }}
  {%- endif -%}
  {%- if raw is string -%}
    {%- set raw = fromjson(raw) -%}
  {%- endif -%}
  {%- set ts = '\\d{4}-\\d{2}-\\d{2}[T ]\\d{2}:\\d{2}:\\d{2}(\\.\\d{1,6})?(Z|[+-]\\d{2}:\\d{2})' -%}
  {%- set result = {'stations': [], 'regions': []} -%}
  {%- for entry in raw.get('stations', []) -%}
    {%- if execute and not (entry | length == 2 and modules.re.fullmatch('\\d{1,18}', entry[0] | string) and modules.re.fullmatch(ts, entry[1] | string)) -%}
      {{ exceptions.raise_compiler_error("gold_rebuild: invalid station window.") }}
    {%- endif -%}
    {%- do result['stations'].append([entry[0] | int, entry[1] | string]) -%}
  {%- endfor -%}
  {%- for entry in raw.get('regions', []) -%}
    {%- if execute and not (entry | length == 3 and modules.re.fullmatch('-?\\d{1,19}', entry[0] | string) and modules.re.fullmatch(ts, entry[1] | string) and modules.re.fullmatch(ts, entry[2] | string)) -%}
      {{ exceptions.raise_compiler_error("gold_rebuild: invalid region window.") }}
    {%- endif -%}
    {%- do result['regions'].append([entry[0] | int, entry[1] | string, entry[2] | string]) -%}
  {%- endfor -%}
  {{ return(result) }}
{%- endmacro %}


{#- `(values (id, 'from'::timestamptz), ...)` for a non-empty window list. -#}
{% macro gold_rebuild_station_values(windows) -%}
(values
  {%- for w in windows %}
  ({{ w[0] }}::bigint, '{{ w[1] }}'::timestamptz){% if not loop.last %},{% endif %}
  {%- endfor %}
)
{%- endmacro %}


{% macro gold_rebuild_region_values(windows) -%}
(values
  {%- for w in windows %}
  ({{ w[0] }}::bigint, '{{ w[1] }}'::timestamptz, '{{ w[2] }}'::timestamptz){% if not loop.last %},{% endif %}
  {%- endfor %}
)
{%- endmacro %}


{#-
  Pre-hook of region_readings_gold: a region-hour whose only contributors were
  made private has nothing left to compute it from, so the merge alone would
  keep the old row. Deleting the window first, in the same transaction as the
  merge, leaves only what the remaining stations produce.
-#}
{% macro gold_rebuild_delete_region_rows() -%}
  {%- set windows = gold_rebuild_windows()['regions'] -%}
  {%- if windows and is_incremental() -%}
delete from {{ this }} as target
using {{ gold_rebuild_region_values(windows) }} as w(region_id, rebuild_from, rebuild_to)
where target.region_id = w.region_id
  and target.date_utc between w.rebuild_from and w.rebuild_to
  {%- endif -%}
{%- endmacro %}
