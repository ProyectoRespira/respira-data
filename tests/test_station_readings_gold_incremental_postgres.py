"""Incremental runs of station_readings_gold match a full build (PostgreSQL + dbt).

Incremental runs read the hourly chain from a bounded window instead of the
whole history (dbt/macros/project_serving/bounded_lookback.sql). These tests
build the real respira_gold and respira_private models on a throwaway database,
run them incrementally after new data arrives, and compare every row the
incremental run wrote with what a full build computes for the same hours.

The data covers what the bounded window has to get right: hourly gaps that are
interpolated, a station that comes back after a gap longer than the lookback,
one whose PM stopped long before the window (forward filled from an old value)
while its temperature kept coming, two sources averaged in the same hour, a
station that starts inside the window, a stale one, and a calibration factor
that starts inside the window.

Needs RESPIRA_PG_TEST_DSN (or RESPIRA_TEST_PG_DSN): a superuser DSN of a
PostgreSQL server the test can create a database on, and dbt next to the
interpreter or on PATH.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pipelines.config.projects import get_project_config
from pipelines.tasks import db
from pipelines.tasks.station_registry import sync_station_inventory
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = REPO_ROOT / "dbt"
DSN = os.getenv("RESPIRA_PG_TEST_DSN") or os.getenv("RESPIRA_TEST_PG_DSN")
MISSING_ROLE = "gold_lookback_test_missing_role"
SEED_DIMENSIONS = (
    "dim_variables",
    "dim_organizations",
    "dim_data_sources",
    "dim_projects",
    "bridge_project_data_sources",
    "bridge_project_organizations",
)
READINGS = {
    "respira_gold": "respira_gold.station_readings_gold",
    "respira_private": "respira_private.station_readings_gold",
}
MODELS = ("station_readings_gold", "respira_private__station_readings_gold")
T0 = datetime(2026, 3, 1, tzinfo=UTC)


def _dbt_executable() -> str | None:
    candidate = Path(sys.executable).with_name("dbt")
    if candidate.exists():
        return str(candidate)
    return shutil.which("dbt")


pytestmark = [
    pytest.mark.skipif(not DSN, reason="RESPIRA_PG_TEST_DSN is not set"),
    pytest.mark.skipif(_dbt_executable() is None, reason="dbt is not installed"),
]


class Warehouse:
    def __init__(self, base_dsn: str, work_dir: Path) -> None:
        self.base_url = make_url(base_dsn)
        self.name = f"gold_lookback_{uuid.uuid4().hex[:12]}"
        self.work_dir = work_dir
        admin = create_engine(self.base_url, isolation_level="AUTOCOMMIT")
        with admin.connect() as conn:
            conn.execute(text(f'create database "{self.name}"'))
        admin.dispose()
        self.url = self.base_url.set(database=self.name)
        self.engine = create_engine(self.url)
        self.station_ids: dict[str, int] = {}
        self._next_id = 1000

    def dbt(self, *args: str) -> None:
        env = dict(os.environ)
        env.update(
            {
                "REMOTE_PG_HOST": self.url.host or "localhost",
                "REMOTE_PG_PORT": str(self.url.port or 5432),
                "REMOTE_PG_USER": self.url.username or "",
                "REMOTE_PG_PASSWORD": self.url.password or "",
                "REMOTE_PG_DB": self.name,
                "REMOTE_PG_SSLMODE": self.url.query.get("sslmode", "disable"),
                "DBT_PROFILES_DIR": str(DBT_DIR),
            }
        )
        cmd = [_dbt_executable() or "dbt", *args, "--project-dir", str(DBT_DIR)]
        cmd += ["--target", "prod"]
        if args[0] in {"run", "seed"}:
            cmd += [
                "--target-path",
                str(self.work_dir / "target"),
                "--log-path",
                str(self.work_dir / "logs"),
                "--threads",
                "1",
            ]
        completed = subprocess.run(
            cmd, cwd=DBT_DIR, env=env, capture_output=True, text=True, check=False
        )
        if completed.returncode != 0:
            raise AssertionError(
                f"dbt {' '.join(args)} failed:\n{completed.stdout[-6000:]}"
            )

    def bootstrap(self) -> None:
        db.ensure_ops_audit_tables(self.engine, strict=True)
        db.ensure_respira_control(
            self.engine,
            backend_role=MISSING_ROLE,
            backend_private_role=f"{MISSING_ROLE}_private",
        )
        db.ensure_respira_control_views(self.engine, backend_role=MISSING_ROLE)
        db.ensure_station_registry_seed_table(self.engine)
        db.ensure_project_inference_tables(
            self.engine, get_project_config("respira_gold")
        )
        db.ensure_station_overrides_table(self.engine, backend_role=MISSING_ROLE)
        if not (DBT_DIR / "dbt_packages" / "dbt_utils").exists():
            self.dbt("deps")
        self.dbt("seed")
        self.dbt("run", "--select", *SEED_DIMENSIONS)
        # Stand-ins for the tables the canonical flows build from Airbyte, with
        # the columns and indexes the serving chain reads.
        self.execute(
            """
            create schema if not exists silver;
            create table core.dim_stations (
                id bigint primary key, code text not null unique, name text,
                description text, latitude double precision,
                longitude double precision, elevation_m double precision,
                status text, properties jsonb, is_pattern_station boolean,
                created_at timestamptz, updated_at timestamptz
            );
            create table core.dim_streams (
                id bigint primary key, code text not null unique, name text,
                station_id bigint not null, variable_id bigint not null,
                data_source_id bigint not null
            );
            create table silver.fct_measurements_silver (
                stream_id bigint not null,
                "timestamp" timestamptz not null,
                value_parsed double precision not null
            );
            create unique index on silver.fct_measurements_silver (stream_id, "timestamp");
            create index on silver.fct_measurements_silver ("timestamp");
            create table respira_gold.calibration_factors (
                station_id bigint, date_start_use timestamptz,
                date_end_use timestamptz, calibration_factor double precision
            );
            insert into respira_control.station_id_registry_seed
                (pairs_loaded, empty_gold_confirmed) values (0, true);
            """
        )

    def execute(self, sql: str, **params) -> None:
        with self.engine.begin() as conn:
            for statement in filter(str.strip, sql.split(";")):
                conn.execute(text(statement), params)

    def add_station(self, code: str, source: str) -> int:
        core_id = self._next_id
        self._next_id += 1
        self.execute(
            """
            insert into core.dim_stations (
                id, code, name, latitude, longitude, status, properties,
                is_pattern_station, created_at
            ) values (
                :id, :code, :code, -25.3, -57.6, 'active',
                cast(:props as jsonb), false, now()
            )
            """,
            id=core_id,
            code=code,
            props=json.dumps({"source": source}),
        )
        self.station_ids[code] = core_id
        return core_id

    def add_series(
        self,
        code: str,
        source: str,
        variable: str,
        *,
        start: datetime,
        end: datetime,
        skip: list[tuple[datetime, datetime]] = (),
        offset: float = 0.0,
    ) -> None:
        """Three samples an hour, at :05, :25 and :45, between start and end.

        Hours inside a `skip` range [from, to) get nothing.
        """
        station_id = self.station_ids[code]
        stream_code = f"{code}_{variable}_{source}"
        self.execute(
            """
            insert into core.dim_streams (
                id, code, name, station_id, variable_id, data_source_id
            )
            select
                (select coalesce(max(id), 0) + 1 from core.dim_streams),
                :code, :code, :station_id, v.id, ds.id
            from core.dim_variables v
            cross join core.dim_data_sources ds
            where v.code = :variable and ds.name = :source
            on conflict (code) do nothing
            """,
            code=stream_code,
            station_id=station_id,
            variable=variable,
            source=source,
        )
        skip_sql = " ".join(
            f"and not (h >= '{lo.isoformat()}'::timestamptz "
            f"and h < '{hi.isoformat()}'::timestamptz)"
            for lo, hi in skip
        )
        self.execute(
            f"""
            insert into silver.fct_measurements_silver (stream_id, "timestamp", value_parsed)
            select
                s.id,
                h + make_interval(mins => minute),
                round((
                    20 + :offset
                    + 12 * sin(extract(epoch from h) / 25000.0 + s.id)
                    + minute / 20.0
                )::numeric, 3)::double precision
            from core.dim_streams s
            cross join generate_series(
                cast(:start as timestamptz), cast(:end as timestamptz), interval '1 hour'
            ) as h
            cross join (values (5), (25), (45)) as minutes(minute)
            where s.code = :code {skip_sql}
            on conflict do nothing
            """,
            code=stream_code,
            start=start,
            end=end,
            offset=offset,
        )

    def build(self, *, full_refresh: bool) -> None:
        if full_refresh:
            # dbt's --full-refresh is refused by a canonical model at parse
            # time; dropping the incremental tables has the same effect.
            self.execute(
                "drop table if exists respira_gold.station_readings_gold;"
                "drop table if exists respira_private.station_readings_gold"
            )
        # The project views too, as the pipeline does: replacing a view drops
        # its dependants (sync_inventory replaces some of them).
        self.dbt(
            "run",
            "--select",
            *(f"+{model}" for model in MODELS),
            "--exclude",
            "path:models/canonical",
        )

    def sync_inventory(self) -> None:
        self.dbt("run", "--selector", "project_respira_gold_station_inventory")
        sync_station_inventory(self.engine, schema_name="respira_gold")

    def readings(self, project: str) -> list[tuple]:
        """Every row; columns 1 and 3 are station_id and date_localtime."""
        with self.engine.connect() as conn:
            rows = conn.execute(
                text(f"select * from {READINGS[project]} order by 2, 4")
            ).all()
        return [tuple(_normalise(value) for value in row) for row in rows]

    def max_hour(self, project: str) -> datetime:
        with self.engine.connect() as conn:
            return conn.execute(
                text(f"select max(date_localtime) from {READINGS[project]}")
            ).scalar_one()

    def drop(self) -> None:
        self.engine.dispose()
        admin = create_engine(self.base_url, isolation_level="AUTOCOMMIT")
        with admin.connect() as conn:
            conn.execute(
                text(
                    "select pg_terminate_backend(pid) from pg_stat_activity "
                    "where datname = :name and pid <> pg_backend_pid()"
                ),
                {"name": self.name},
            )
            conn.execute(text(f'drop database if exists "{self.name}"'))
        admin.dispose()


def _normalise(value):
    # Equal up to float noise: sums in a different order are allowed to differ
    # in the last bits, anything else is a real difference.
    if isinstance(value, float):
        return round(value, 9)
    return value


def _hours(n: float) -> timedelta:
    return timedelta(hours=n)


@pytest.fixture(scope="module")
def warehouse(tmp_path_factory):
    wh = Warehouse(DSN, tmp_path_factory.mktemp("gold_lookback"))
    try:
        wh.bootstrap()
        yield wh
    finally:
        wh.drop()


def _load_history(wh: Warehouse, until: datetime) -> None:
    """Ten days of history up to `until`, one station per case."""
    begin = until - timedelta(days=10)

    # Continuous, with short PM gaps that get interpolated and one hour with
    # no pm10 at all; temperature too.
    wh.add_station("ST_CONT", "AireLibre")
    for variable, offset in (("pm1", -3), ("pm25", 0), ("pm10", 6)):
        skips = [(until - _hours(30), until - _hours(27))]
        if variable == "pm10":
            skips.append((until - _hours(60), until - _hours(59)))
        wh.add_series(
            "ST_CONT",
            "airelibre_airbyte",
            variable,
            start=begin,
            end=until,
            skip=skips,
            offset=offset,
        )
    wh.add_series(
        "ST_CONT", "airelibre_airbyte", "temperature_c", start=begin, end=until
    )

    # Two days of data, then silent for longer than the whole lookback.
    wh.add_station("ST_GAP", "AireLibre")
    for variable in ("pm1", "pm25", "pm10"):
        wh.add_series(
            "ST_GAP",
            "airelibre_airbyte",
            variable,
            start=begin,
            end=begin + timedelta(days=2),
        )

    # PM stopped six days ago; temperature kept coming, so the spine keeps
    # going and the PM values in the window are the last ones carried forward.
    wh.add_station("ST_PM_STOPPED", "AireLibre")
    for variable in ("pm1", "pm25", "pm10"):
        wh.add_series(
            "ST_PM_STOPPED",
            "airelibre_airbyte",
            variable,
            start=begin,
            end=until - timedelta(days=6),
        )
    wh.add_series(
        "ST_PM_STOPPED",
        "airelibre_airbyte",
        "temperature_c",
        start=begin,
        end=until,
    )

    # Two sources of pm25 averaged in the same hour; both stop five days ago
    # in the same hour and come back later.
    wh.add_station("ST_TWO_SOURCES", "AireLibre")
    for source, offset in (("airelibre_airbyte", 0), ("respira_airbyte", 9)):
        wh.add_series(
            "ST_TWO_SOURCES",
            source,
            "pm25",
            start=begin,
            end=until - timedelta(days=5),
            offset=offset,
        )

    # Only old data: nothing in the window, its history must stay as built.
    wh.add_station("ST_STALE", "AireLibre")
    wh.add_series(
        "ST_STALE",
        "airelibre_airbyte",
        "pm25",
        start=begin,
        end=begin + timedelta(days=3),
    )

    # Calibration starting inside the window.
    wh.execute(
        """
        insert into respira_gold.calibration_factors values
            (:station_id, :from_, null, 1.25)
        """,
        station_id=wh.station_ids["ST_CONT"],
        from_=until - _hours(20),
    )


def _load_new_data(wh: Warehouse, previous_until: datetime, until: datetime) -> None:
    """What arrives between two runs."""
    start = previous_until + _hours(1)
    for variable, offset in (("pm1", -3), ("pm25", 0), ("pm10", 6)):
        wh.add_series(
            "ST_CONT",
            "airelibre_airbyte",
            variable,
            start=start,
            end=until,
            offset=offset,
        )
    wh.add_series(
        "ST_CONT", "airelibre_airbyte", "temperature_c", start=start, end=until
    )
    for variable in ("pm1", "pm25", "pm10"):
        wh.add_series(
            "ST_GAP", "airelibre_airbyte", variable, start=until - _hours(8), end=until
        )
    wh.add_series(
        "ST_PM_STOPPED", "airelibre_airbyte", "temperature_c", start=start, end=until
    )
    for source, offset in (("airelibre_airbyte", 0), ("respira_airbyte", 9)):
        wh.add_series(
            "ST_TWO_SOURCES",
            source,
            "pm25",
            start=until - _hours(5),
            end=until,
            offset=offset,
        )

    # A station that starts inside the window.
    is_new = "ST_NEW" not in wh.station_ids
    if is_new:
        wh.add_station("ST_NEW", "AireLibre")
    wh.add_series(
        "ST_NEW", "airelibre_airbyte", "pm25", start=until - _hours(12), end=until
    )
    if is_new:
        wh.sync_inventory()


def test_incremental_runs_write_what_a_full_build_computes(warehouse):
    wh = warehouse
    first_until = T0
    _load_history(wh, first_until)
    wh.sync_inventory()
    wh.build(full_refresh=True)

    built_first = {project: wh.readings(project) for project in READINGS}
    assert all(built_first.values())

    # Two incremental runs, as the hourly pipeline would do them. Each writes
    # the hours from its `start`: the newest stored hour minus two days.
    until = first_until
    run_starts = []
    for step_hours in (6, 3):
        previous_until = until
        until = until + _hours(step_hours)
        _load_new_data(wh, previous_until, until)
        run_starts.append(
            {project: wh.max_hour(project) - timedelta(days=2) for project in READINGS}
        )
        wh.build(full_refresh=False)
    first_starts, starts = run_starts

    incremental = {project: wh.readings(project) for project in READINGS}

    wh.build(full_refresh=True)
    full = {project: wh.readings(project) for project in READINGS}

    for project in READINGS:
        start = starts[project]
        written = [row for row in incremental[project] if row[3] >= start]
        expected = [row for row in full[project] if row[3] >= start]
        assert written, project
        assert written == expected, project

        # Rows older than anything an incremental run wrote are untouched.
        first_start = first_starts[project]
        older_before = [row for row in built_first[project] if row[3] < first_start]
        older_after = [row for row in incremental[project] if row[3] < first_start]
        assert older_after == older_before, project

    # The cases are really in the window.
    with wh.engine.connect() as conn:
        station_ids = dict(
            conn.execute(
                text(
                    "select station_code, station_id from respira_control.station_id_registry"
                )
            ).all()
        )
    start = starts["respira_gold"]
    in_window = {row[1] for row in full["respira_gold"] if row[3] >= start}
    for code in ("ST_GAP", "ST_PM_STOPPED", "ST_TWO_SOURCES", "ST_NEW"):
        assert station_ids[code] in in_window, code
    assert station_ids["ST_STALE"] not in in_window
