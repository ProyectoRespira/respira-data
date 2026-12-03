-- respira_control.effective_station_policy -- the single resolution of whether
-- an air-quality station is public, shared by this pipeline (routing, gold)
-- and respira-webapp (Admin, API). Both read this view instead of each
-- re-implementing the precedence, so they can never disagree about a station.
--
-- Applied by warehouse_bootstrap after ensure_respira_control (DATA 01), which
-- creates the schema and the tables read here. One row per station_catalog
-- row; the catalog itself is refreshed by the project pipeline.
--
-- Precedence:
--   1. 'station': an explicit station_publication_policy row wins, public or
--      private. Policies are keyed by catalog codes; a station policy for a
--      code outside the catalog simply produces no row here, and the routing
--      snapshot (DATA 04) refuses to run while a public one exists, so a typo
--      cannot silently publish nothing or the wrong station.
--   2. 'source': otherwise, when every one of the station's sources has a
--      source_publication_policy row. The station is public only if all of
--      them are public, and then publishes from the latest of their
--      publish_from, so no reading becomes visible before every source
--      involved allows it. One explicitly private source makes it private,
--      still decided by 'source'.
--   3. 'default': otherwise private. That is a station with at least one
--      source that has no policy row (unknown or new), or with no sources at
--      all: nothing becomes public by omission.

-- A public row whose publish_from is in the future is still is_public = true
-- here. The view states the decision; consumers apply the date (gold publishes
-- readings from publish_from on, the webapp hides the station until then).
-- publish_from is null whenever the station is not public, so a stale date
-- left on a private policy row cannot be read as a publication date.
--
-- create or replace keeps this idempotent. It cannot drop, rename or retype an
-- existing column -- PostgreSQL rejects that -- so such a change needs an
-- explicit drop view in the same release.
--
-- This file contains no percent sign anywhere, comments included: statements
-- reach PostgreSQL through psycopg, which rejects one before the server sees
-- it. See 04_station_overrides_table.sql for the full story.

create or replace view respira_control.effective_station_policy as
with station_sources as (
    select
        catalog.station_code,
        unnest(catalog.source_codes) as source_code
    from respira_control.station_catalog as catalog
),

source_rollup as (
    select
        ss.station_code,
        -- A source without a policy row leaves sp null: the station is then
        -- not covered by source policy and falls through to 'default'.
        bool_and(sp.source_code is not null) as all_sources_have_policy,
        bool_and(coalesce(sp.is_public, false)) as all_sources_public,
        max(sp.publish_from) as latest_publish_from
    from station_sources as ss
    left join respira_control.source_publication_policy as sp
        on sp.source_code = ss.source_code
    group by ss.station_code
),

resolved as (
    select
        catalog.station_code,
        catalog.station_id,
        case
            when station_policy.station_code is not null then 'station'
            when coalesce(source_rollup.all_sources_have_policy, false)
                then 'source'
            else 'default'
        end as decision_source,
        station_policy.is_public as station_is_public,
        source_rollup.all_sources_public as sources_are_public,
        station_policy.publish_from as station_publish_from,
        source_rollup.latest_publish_from as source_publish_from
    from respira_control.station_catalog as catalog
    left join respira_control.station_publication_policy as station_policy
        on station_policy.station_code = catalog.station_code
    left join source_rollup
        on source_rollup.station_code = catalog.station_code
)

select
    resolved.station_code,
    resolved.station_id,
    case resolved.decision_source
        when 'station' then resolved.station_is_public
        when 'source' then resolved.sources_are_public
        else false
    end as is_public,
    case
        when resolved.decision_source = 'station' and resolved.station_is_public
            then resolved.station_publish_from
        when resolved.decision_source = 'source' and resolved.sources_are_public
            then resolved.source_publish_from
    end as publish_from,
    resolved.decision_source
from resolved;

comment on view respira_control.effective_station_policy is
'Effective publication decision per station_catalog row: station policy; else, when every source has a policy, public only if all are public (from the latest publish_from); else private. Shared by the pipeline and respira-webapp.';
comment on column respira_control.effective_station_policy.publish_from is
'When public data starts. Null whenever is_public is false. May be in the future: consumers apply it.';
comment on column respira_control.effective_station_policy.decision_source is
'station: an explicit station policy decided. source: every source has a policy, and they decided. default: some source has no policy, so private by omission.';

-- The backend reads the decision; it never needs the view's base tables for
-- that, because a view runs with its owner's (the pipeline's) privileges. Same
-- skip-with-notice pattern as station_overrides when the role is absent.
-- Revoke-then-grant, like the role blocks of 05_respira_control.sql, so a
-- privilege once granted by hand does not survive a bootstrap. 05 grants the
-- same SELECT when it runs after this view exists; this block is what grants
-- it on the first bootstrap, when 05 ran before the view was created.
do $$
begin
    if exists (select 1 from pg_roles where rolname = '{backend_role}') then
        grant usage on schema respira_control to {backend_role};
        revoke all on respira_control.effective_station_policy from {backend_role};
        grant select on respira_control.effective_station_policy to {backend_role};
    else
        raise notice
            'Role {backend_role} not found; skipping effective_station_policy grants.';
    end if;
end
$$;
