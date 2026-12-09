-- respira_control.station_id_registry_seed -- the explicit record that the
-- station registry was seeded by the one-off initial load
-- (pipelines/flows/station_registry_initial_load.py).
--
-- The registry sync refuses to assign ids until this row exists. Without it,
-- the only signal would be "is gold stations empty?", and gold can be empty for
-- reasons that have nothing to do with a fresh environment (a failed or empty
-- rebuild, a wrong schema): the sync would then number every station from 1
-- and the ids the API already published would point at other stations.
--
-- Pipeline-internal: the backend gets no privilege on it. One row at most.
-- Applied by warehouse_bootstrap after ensure_respira_control (DATA 01), which
-- creates the schema.
--
-- This file contains no percent sign anywhere, comments included: statements
-- reach PostgreSQL through psycopg, which rejects one before the server sees
-- it. See 04_station_overrides_table.sql for the full story.

create table if not exists respira_control.station_id_registry_seed (
    singleton boolean not null default true,
    seeded_at timestamptz not null default now(),
    pairs_loaded integer not null,
    empty_gold_confirmed boolean not null default false,
    next_station_id bigint null,
    constraint station_id_registry_seed_pkey primary key (singleton),
    constraint station_id_registry_seed_singleton check (singleton),
    constraint station_id_registry_seed_pairs_loaded_check check (pairs_loaded >= 0),
    -- A seed with no pairs is only valid when the operator confirmed that gold
    -- was empty on purpose (a fresh environment).
    constraint station_id_registry_seed_empty_confirmed_check
        check (pairs_loaded > 0 or empty_gold_confirmed)
);

comment on table respira_control.station_id_registry_seed is
'One row, written by station_registry_initial_load: the registry was seeded with the ids gold exposed. The registry sync refuses to run without it.';
comment on column respira_control.station_id_registry_seed.pairs_loaded is
'station_code -> id pairs read from gold stations by the load that seeded the registry.';
comment on column respira_control.station_id_registry_seed.empty_gold_confirmed is
'True when the operator confirmed an empty gold stations table (fresh environment) instead of loading pairs.';
comment on column respira_control.station_id_registry_seed.next_station_id is
'Next value station_id_seq would give right after the seed.';
