"""A throwaway warehouse that builds the real respira_gold dbt project.

Used by the PostgreSQL integration tests of gold routing (DATA 06) and
visibility reconciliation (DATA 07). Each harness creates its own database on
the server RESPIRA_PG_TEST_DSN (or RESPIRA_TEST_PG_DSN) points at, so it never
touches the schemas the other PostgreSQL tests drop and recreate, and drops it
at the end.

What is real: the respira_control, ops, inference and station_overrides DDL
the bootstrap applies, the shared seeds and the seed-only canonical dimensions
(built by dbt), the station inventory sync, the routing snapshot, and every
respira_gold model. What is stood in for: dim_stations, dim_streams and
fct_measurements_silver, which the canonical flows would build from Airbyte
tables; here they are plain tables with the columns gold reads.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from pipelines.config.projects import get_project_config
from pipelines.tasks import db
from pipelines.tasks.reconciliation import (
    ReconciliationPlan,
    apply_gold_reconciliation,
    prepare_gold_reconciliation,
)
from pipelines.tasks.routing import RoutingSnapshot, take_routing_snapshot
from pipelines.tasks.station_registry import sync_station_inventory
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = REPO_ROOT / "dbt"
DSN = os.getenv("RESPIRA_PG_TEST_DSN") or os.getenv("RESPIRA_TEST_PG_DSN")
MISSING_ROLE = "gold_routing_test_missing_role"

_SEED_DIMENSIONS = (
    "dim_variables",
    "dim_organizations",
    "dim_data_sources",
    "dim_projects",
    "bridge_project_data_sources",
    "bridge_project_organizations",
)
PM_VARIABLES = ("pm1", "pm25", "pm10")
INCREMENTAL_GOLD_TABLES = (
    "station_readings_gold",
    "region_readings_gold",
    "station_inference_features",
)


def dbt_executable() -> str | None:
    candidate = Path(sys.executable).with_name("dbt")
    if candidate.exists():
        return str(candidate)
    return shutil.which("dbt")


class GoldWarehouse:
    def __init__(self, base_dsn: str, work_dir: Path) -> None:
        self.base_url = make_url(base_dsn)
        self.name = f"gold_routing_{uuid.uuid4().hex[:12]}"
        self.work_dir = work_dir
        admin = create_engine(self.base_url, isolation_level="AUTOCOMMIT")
        with admin.connect() as conn:
            conn.execute(text(f'create database "{self.name}"'))
        admin.dispose()
        self.url = self.base_url.set(database=self.name)
        self.engine = create_engine(self.url)
        self._next_core_id = 1000
        self.core_ids: dict[str, int] = {}

    # -- dbt -------------------------------------------------------------

    def dbt(
        self,
        *args: str,
        vars_payload: dict | None = None,
        env_extra: dict[str, str] | None = None,
        check: bool = True,
    ) -> subprocess.CompletedProcess:
        env = {
            key: value
            for key, value in os.environ.items()
            if key not in {"ROUTING_MODE", "DBT_TARGET"}
        }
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
        env.update(env_extra or {})
        cmd = [
            dbt_executable() or "dbt",
            *args,
            "--project-dir",
            str(DBT_DIR),
            "--target",
            "prod",
        ]
        if args and args[0] in {"run", "test", "seed", "compile", "build"}:
            cmd += [
                "--target-path",
                str(self.work_dir / "target"),
                "--log-path",
                str(self.work_dir / "logs"),
                # As in production (DBT_THREADS=1): parallel view replacement
                # deadlocks on PostgreSQL's catalog.
                "--threads",
                "1",
            ]
        if vars_payload:
            cmd += ["--vars", json.dumps(vars_payload)]
        completed = subprocess.run(
            cmd, cwd=DBT_DIR, env=env, capture_output=True, text=True, check=False
        )
        if check and completed.returncode != 0:
            raise AssertionError(
                f"dbt {' '.join(args)} failed:\n{completed.stdout[-6000:]}"
            )
        return completed

    def build_gold(
        self,
        snapshot: RoutingSnapshot | None,
        *,
        full_refresh: bool = False,
        extra_vars: dict | None = None,
        check: bool = True,
        env_extra: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess:
        vars_payload = dict(snapshot.dbt_vars()) if snapshot else {}
        vars_payload.update(extra_vars or {})
        args = ["run", "--selector", "project_respira_gold"]
        if full_refresh:
            # dbt's --full-refresh is refused by a canonical model at parse
            # time; dropping gold's incremental tables has the same effect.
            self.reset_gold_incrementals()
        return self.dbt(
            *args, vars_payload=vars_payload or None, check=check, env_extra=env_extra
        )

    def test_gold_routing(
        self, snapshot: RoutingSnapshot, *, check: bool = False
    ) -> subprocess.CompletedProcess:
        return self.dbt(
            "test",
            "--select",
            "routing_no_unpublished_station_in_gold",
            "routing_no_reading_before_publish_from",
            "int_published_stations",
            vars_payload=snapshot.dbt_vars(),
            check=check,
        )

    def reset_gold_incrementals(self) -> None:
        with self.engine.begin() as conn:
            for table in INCREMENTAL_GOLD_TABLES:
                conn.execute(text(f"drop table if exists respira_gold.{table} cascade"))

    # -- setup -----------------------------------------------------------

    def bootstrap(self) -> None:
        db.ensure_ops_audit_tables(self.engine, strict=True)
        db.ensure_respira_control(
            self.engine,
            backend_role=MISSING_ROLE,
            backend_private_role=f"{MISSING_ROLE}_private",
        )
        db.ensure_respira_control_views(self.engine, backend_role=MISSING_ROLE)
        db.ensure_station_registry_seed_table(self.engine)
        # Creates the respira_gold schema, which station_overrides expects.
        db.ensure_project_inference_tables(
            self.engine, get_project_config("respira_gold")
        )
        db.ensure_station_overrides_table(self.engine, backend_role=MISSING_ROLE)
        if not (DBT_DIR / "dbt_packages" / "dbt_utils").exists():
            self.dbt("deps")
        self.dbt("seed")
        self.dbt("run", "--select", *_SEED_DIMENSIONS)
        with self.engine.begin() as conn:
            conn.execute(text("create schema if not exists silver"))
            conn.execute(
                text(
                    """
                    create table core.dim_stations (
                        id bigint primary key,
                        code text not null unique,
                        name text,
                        description text,
                        latitude double precision,
                        longitude double precision,
                        elevation_m double precision,
                        status text,
                        properties jsonb,
                        is_pattern_station boolean,
                        created_at timestamptz,
                        updated_at timestamptz
                    )
                    """
                )
            )
            conn.execute(
                text(
                    """
                    create table core.dim_streams (
                        id bigint primary key,
                        code text not null unique,
                        name text,
                        station_id bigint not null,
                        variable_id bigint not null,
                        data_source_id bigint not null
                    )
                    """
                )
            )
            conn.execute(
                text(
                    """
                    create table silver.fct_measurements_silver (
                        stream_id bigint not null,
                        "timestamp" timestamptz not null,
                        value_parsed double precision
                    )
                    """
                )
            )
            # A fresh environment: no gold ids to preserve.
            conn.execute(
                text(
                    "insert into respira_control.station_id_registry_seed "
                    "(pairs_loaded, empty_gold_confirmed) values (0, true)"
                )
            )

    def add_station(
        self,
        code: str,
        source: str,
        *,
        latitude: float = -25.30,
        longitude: float = -57.55,
        pattern: bool = False,
    ) -> int:
        core_id = self._next_core_id
        self._next_core_id += 1
        with self.engine.begin() as conn:
            conn.execute(
                text(
                    """
                    insert into core.dim_stations (
                        id, code, name, latitude, longitude, status, properties,
                        is_pattern_station, created_at
                    ) values (
                        :id, :code, :code, :lat, :lon, 'active',
                        cast(:props as jsonb), :pattern, now()
                    )
                    """
                ),
                {
                    "id": core_id,
                    "code": code,
                    "lat": latitude,
                    "lon": longitude,
                    "props": json.dumps({"source": source}),
                    "pattern": pattern,
                },
            )
            conn.execute(
                text(
                    """
                    insert into core.dim_streams (
                        id, code, name, station_id, variable_id, data_source_id
                    )
                    select
                        :id * 10 + row_number() over (order by v.code),
                        :code || ':' || v.code, :code || ':' || v.code,
                        :id, v.id, ds.id
                    from core.dim_variables v
                    cross join core.dim_data_sources ds
                    where v.code = any(:variables) and ds.name = :source
                    """
                ),
                {
                    "id": core_id,
                    "code": code,
                    "variables": list(PM_VARIABLES),
                    "source": source,
                },
            )
        self.core_ids[code] = core_id
        return core_id

    def add_hourly_pm(
        self, code: str, *, start: datetime, hours: int, pm25: float
    ) -> None:
        """One sample per hour, ten minutes past, for pm1/pm25/pm10."""
        with self.engine.begin() as conn:
            conn.execute(
                text(
                    """
                    insert into silver.fct_measurements_silver (
                        stream_id, "timestamp", value_parsed
                    )
                    select
                        s.id,
                        :start + make_interval(hours => h) + interval '10 minutes',
                        case v.code
                            when 'pm1' then :pm25 * 0.8
                            when 'pm10' then :pm25 * 1.5
                            else :pm25
                        end
                    from core.dim_streams s
                    join core.dim_variables v on v.id = s.variable_id
                    cross join generate_series(0, :hours - 1) as h
                    where s.station_id = :station_id
                    """
                ),
                {
                    "start": start,
                    "hours": hours,
                    "pm25": pm25,
                    "station_id": self.core_ids[code],
                },
            )

    def sync_inventory(self) -> None:
        self.dbt("run", "--selector", "project_respira_gold_station_inventory")
        sync_station_inventory(self.engine, schema_name="respira_gold")

    def set_station_policy(
        self, code: str, *, is_public: bool, publish_from: datetime | None
    ) -> None:
        with self.engine.begin() as conn:
            conn.execute(
                text(
                    """
                    insert into respira_control.station_publication_policy (
                        station_code, is_public, publish_from, reason, updated_by
                    ) values (:code, :public, :publish_from, 'test', 'test@example.org')
                    on conflict (station_code) do update set
                        is_public = excluded.is_public,
                        publish_from = excluded.publish_from,
                        updated_at = now()
                    """
                ),
                {"code": code, "public": is_public, "publish_from": publish_from},
            )

    def snapshot(self, mode: str, run_id: str | None = None) -> RoutingSnapshot:
        return take_routing_snapshot(
            self.engine, run_id=run_id or f"run-{uuid.uuid4().hex[:8]}", mode=mode
        )

    def reconcile_and_build(self, snapshot: RoutingSnapshot) -> ReconciliationPlan:
        """What project_pipeline does for gold in enforce mode (DATA 07)."""
        project = get_project_config("respira_gold")
        plan = prepare_gold_reconciliation(self.engine, project, snapshot)
        self.build_gold(snapshot, extra_vars=plan.dbt_vars())
        apply_gold_reconciliation(self.engine, project, snapshot, plan)
        return plan

    def add_forecast(self, code: str, *, as_of: datetime, aqi: float) -> None:
        with self.engine.begin() as conn:
            run_id = conn.execute(
                text(
                    """
                    insert into respira_gold.inference_runs (
                        id, flow_run_id, as_of, window_hours, min_points,
                        model_6h_version, model_12h_version, started_at, status
                    ) values (
                        gen_random_uuid(), 'test', :as_of, 24, 18, 'x', 'x',
                        now(), 'success'
                    )
                    returning id
                    """
                ),
                {"as_of": as_of},
            ).scalar_one()
            conn.execute(
                text(
                    """
                    insert into respira_gold.inference_results (
                        id, inference_run_id, station_id, forecast_6h,
                        forecast_12h, aqi_input
                    ) values (
                        gen_random_uuid(), :run_id, :sid, '[]'::jsonb,
                        jsonb_build_array(jsonb_build_object(
                            'value', cast(:aqi as double precision),
                            'timestamp', cast(:as_of as text))),
                        '[]'::jsonb
                    )
                    """
                ),
                {
                    "run_id": run_id,
                    "sid": self.station_id(code),
                    "aqi": aqi,
                    "as_of": as_of,
                },
            )

    def forecast_count(self, code: str) -> int:
        return int(
            self.scalar(
                "select count(*) from respira_gold.inference_results "
                "where station_id = :sid",
                sid=self.station_id(code),
            )
        )

    def region_avgs(self) -> list[float]:
        return [
            round(float(row["avg"]), 6)
            for row in self.rows(
                "select pm2_5_region_avg as avg from respira_gold.region_readings_gold "
                "order by region_id, date_utc"
            )
        ]

    def gold_fingerprint(self) -> dict[str, list]:
        """Contents of every gold table reconciliation touches, for comparing."""
        return {
            "stations": self.rows(
                "select id, station_code, region_id from respira_gold.stations "
                "order by id"
            ),
            "readings": self.rows(
                "select station_id, date_localtime, pm2_5, aqi_pm2_5 "
                "from respira_gold.station_readings_gold order by 1, 2"
            ),
            "regions": self.rows(
                "select region_id, date_utc, round(pm2_5_region_avg::numeric, 6) as a "
                "from respira_gold.region_readings_gold order by 1, 2"
            ),
            "features": self.rows(
                "select station_id, date_utc, "
                "round(pm2_5_region_avg::numeric, 6) as a "
                "from respira_gold.station_inference_features order by 1, 2"
            ),
            "forecasts": self.rows(
                "select station_id, count(*) as n from respira_gold.inference_results "
                "group by 1 order by 1"
            ),
        }

    # -- reads -----------------------------------------------------------

    def scalar(self, sql: str, **params):
        with self.engine.connect() as conn:
            return conn.execute(text(sql), params).scalar()

    def rows(self, sql: str, **params) -> list:
        with self.engine.connect() as conn:
            return list(conn.execute(text(sql), params).mappings())

    def station_id(self, code: str) -> int:
        return int(
            self.scalar(
                "select station_id from respira_control.station_id_registry "
                "where station_code = :code",
                code=code,
            )
        )

    def gold_station_codes(self) -> set[str]:
        return {
            row["station_code"]
            for row in self.rows("select station_code from respira_gold.stations")
        }

    def reading_bounds(self, code: str) -> tuple[datetime | None, datetime | None, int]:
        row = self.rows(
            """
            select min(date_localtime) as first, max(date_localtime) as last,
                   count(*) as n
            from respira_gold.station_readings_gold
            where station_id = :sid
            """,
            sid=self.station_id(code),
        )[0]
        return row["first"], row["last"], int(row["n"])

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


def hour_floor(moment: datetime) -> datetime:
    return moment.replace(minute=0, second=0, microsecond=0)


def hours_ago(now: datetime, hours: int) -> datetime:
    return now - timedelta(hours=hours)
