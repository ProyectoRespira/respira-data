"""Shared PostgreSQL harness for the DATA 08 publication integrity tests.

Creates a throwaway database on the server RESPIRA_PG_TEST_DSN (or
RESPIRA_TEST_PG_DSN) points at, as a superuser, bootstraps respira_control
and ops with the real provisioning functions, and stands in for respira_gold
with plain tables holding the columns the integrity checks read. Station ids
come from the real station_id_registry sequence, decisions from the real
effective_station_policy view, and snapshots from the real routing code
whenever it supports the requested mode.

Also renders the dbt singular tests in dbt/tests/respira_gold/
publication_integrity outside dbt (``render_dbt_test``): ref() and source()
become the harness's relations, and the project macros the tests call are
loaded from dbt/macros/publication_integrity.sql. That keeps the dbt tests
exercised against PostgreSQL without building the whole gold project.
"""

from __future__ import annotations

import os
import re
import secrets
import types
from datetime import datetime
from pathlib import Path
from typing import Any

from pipelines.tasks import db
from pipelines.tasks import routing as routing_mod
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

DSN = os.environ.get("RESPIRA_PG_TEST_DSN") or os.environ.get("RESPIRA_TEST_PG_DSN")
REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_TESTS_DIR = REPO_ROOT / "dbt" / "tests" / "respira_gold" / "publication_integrity"
DBT_MACROS = REPO_ROOT / "dbt" / "macros" / "publication_integrity.sql"
GOLD = "pi_gold"

# Bootstrap without backend roles: grants are skipped with a notice. The role
# tests (test_backend_roles_live_postgres.py) cover the grants.
_ABSENT_ROLE = "pi_absent_backend_role"


class IntegrityWarehouse:
    def __init__(self, dsn: str) -> None:
        self.suffix = secrets.token_hex(4)
        self.database = f"pi_test_{self.suffix}"
        server_url = make_url(dsn)
        self._server = create_engine(server_url, isolation_level="AUTOCOMMIT")
        with self._server.connect() as conn:
            conn.execute(text(f"create database {self.database}"))
        self.engine = create_engine(server_url.set(database=self.database))
        self._run = 0

    # -- lifecycle ---------------------------------------------------------

    def bootstrap(self) -> None:
        db.ensure_ops_audit_tables(self.engine, strict=True)
        db.ensure_respira_control(
            self.engine,
            backend_role=_ABSENT_ROLE,
            backend_private_role=f"{_ABSENT_ROLE}_private",
        )
        db.ensure_respira_control_views(self.engine, backend_role=_ABSENT_ROLE)
        db.ensure_station_registry_seed_table(self.engine)
        self.execute(
            f"""
            create schema {GOLD};
            create table {GOLD}.stations (
                id bigint primary key,
                station_code text not null,
                name text not null,
                latitude double precision,
                longitude double precision,
                region_id bigint,
                is_station_on boolean not null default true
            );
            create table {GOLD}.station_readings_gold (
                station_id bigint not null,
                date_localtime timestamptz not null,
                pm2_5 double precision,
                primary key (station_id, date_localtime)
            );
            create table {GOLD}.station_inference_features (
                station_id bigint not null,
                date_utc timestamptz not null,
                pm2_5 double precision,
                primary key (station_id, date_utc)
            );
            create table {GOLD}.region_readings_gold (
                region_id bigint not null,
                date_utc timestamptz not null,
                pm2_5_region_avg double precision,
                pm2_5_region_max double precision,
                primary key (region_id, date_utc)
            );
            """
        )

    def drop(self) -> None:
        self.engine.dispose()
        with self._server.connect() as conn:
            conn.execute(text(f"drop database if exists {self.database} with (force)"))
        self._server.dispose()

    # -- plumbing ----------------------------------------------------------

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> None:
        with self.engine.begin() as conn:
            if params is None:
                conn.exec_driver_sql(sql)
            else:
                conn.execute(text(sql), params)

    def rows(self, sql: str, params: dict[str, Any] | None = None) -> list[dict]:
        with self.engine.connect() as conn:
            return [dict(r) for r in conn.execute(text(sql), params or {}).mappings()]

    def scalar(self, sql: str, params: dict[str, Any] | None = None) -> Any:
        with self.engine.connect() as conn:
            return conn.execute(text(sql), params or {}).scalar_one()

    # -- control plane -----------------------------------------------------

    def add_station(
        self, code: str, sources: list[str], *, name: str | None = None
    ) -> int:
        """Register a station (real sequence) and put it in the catalog."""
        with self.engine.begin() as conn:
            station_id = conn.execute(
                text(
                    "insert into respira_control.station_id_registry (station_code) "
                    "values (:code) returning station_id"
                ),
                {"code": code},
            ).scalar_one()
            conn.execute(
                text(
                    "insert into respira_control.station_catalog "
                    "(station_code, station_id, name, source_codes, region_code, "
                    " is_active, refreshed_at) "
                    "values (:code, :id, :name, cast(:sources as text[]), "
                    " 'GRAN_ASUNCION', true, now())"
                ),
                {
                    "code": code,
                    "id": station_id,
                    "name": name or f"Station {code}",
                    "sources": sorted(sources),
                },
            )
        return int(station_id)

    def station_id(self, code: str) -> int:
        return int(
            self.scalar(
                "select station_id from respira_control.station_id_registry "
                "where station_code = :code",
                {"code": code},
            )
        )

    def _policy(
        self,
        table: str,
        key: str,
        code: str,
        is_public: bool,
        publish_from: datetime | None,
    ) -> None:
        self.execute(
            f"""
            insert into respira_control.{table}
                ({key}, is_public, publish_from, reason, updated_by)
            values (:code, :public, :from_, 'integrity test', 'test@example.test')
            on conflict ({key}) do update
                set is_public = excluded.is_public,
                    publish_from = excluded.publish_from,
                    updated_at = now()
            """,
            {"code": code, "public": is_public, "from_": publish_from},
        )

    def source_policy(
        self, source: str, is_public: bool, publish_from: datetime | None = None
    ) -> None:
        self._policy(
            "source_publication_policy", "source_code", source, is_public, publish_from
        )

    def station_policy(
        self, code: str, is_public: bool, publish_from: datetime | None = None
    ) -> None:
        self._policy(
            "station_publication_policy", "station_code", code, is_public, publish_from
        )

    def clear_station_policy(self, code: str) -> None:
        self.execute(
            "delete from respira_control.station_publication_policy "
            "where station_code = :code",
            {"code": code},
        )

    def effective(self) -> dict[str, dict]:
        return {
            row["station_code"]: row
            for row in self.rows(
                "select * from respira_control.effective_station_policy"
            )
        }

    def snapshot(self, mode: str = "report") -> str:
        """Take a routing snapshot of the current policies; return its run id.

        Uses pipelines.tasks.routing when it supports ``mode``. Before DATA 06
        it only supports report, so an enforce snapshot is written here from
        the same view, with the same counts, the way the routing code would.
        """
        self._run += 1
        run_id = f"pi-{self.suffix}-{self._run}"
        supported = getattr(
            routing_mod, "SUPPORTED_ROUTING_MODES", routing_mod.ROUTING_MODES
        )
        if mode in supported:
            routing_mod.take_routing_snapshot(self.engine, run_id=run_id, mode=mode)
            return run_id
        rows = self.rows(
            "select station_code, station_id, is_public, publish_from, "
            "decision_source from respira_control.effective_station_policy"
        )
        decisions = routing_mod.validate_decisions(rows, [])
        public, private, default_private = routing_mod.count_decisions(decisions)
        with self.engine.begin() as conn:
            conn.execute(
                text(
                    "insert into respira_control.station_routing_run "
                    "(run_id, mode, public_count, private_count, "
                    " default_private_count) "
                    "values (:run_id, :mode, :pub, :priv, :dflt)"
                ),
                {
                    "run_id": run_id,
                    "mode": mode,
                    "pub": public,
                    "priv": private,
                    "dflt": default_private,
                },
            )
            conn.execute(
                text(
                    "insert into respira_control.station_routing "
                    "(run_id, station_code, station_id, is_public, publish_from, "
                    " decision_source) "
                    "values (:run_id, :code, :id, :public, :from_, :source)"
                ),
                [
                    {
                        "run_id": run_id,
                        "code": d.station_code,
                        "id": d.station_id,
                        "public": d.is_public,
                        "from_": d.publish_from,
                        "source": d.decision_source,
                    }
                    for d in decisions
                ],
            )
        return run_id

    def routing(self, run_id: str) -> dict[str, dict]:
        return {
            row["station_code"]: row
            for row in self.rows(
                "select * from respira_control.station_routing where run_id = :r",
                {"r": run_id},
            )
        }

    def snapshot_time(self, run_id: str) -> datetime:
        return self.scalar(
            "select created_at from respira_control.station_routing_run "
            "where run_id = :r",
            {"r": run_id},
        )

    # -- gold stand-in -----------------------------------------------------

    def publish(
        self,
        code: str,
        *,
        readings: list[tuple[datetime, float]] = (),
        region_id: int | None = 1,
        latitude: float = -25.3,
        longitude: float = -57.6,
        features: bool = False,
    ) -> int:
        """Put a station and its readings into the gold stand-in."""
        station_id = self.station_id(code)
        with self.engine.begin() as conn:
            conn.execute(
                text(
                    f"insert into {GOLD}.stations "
                    "(id, station_code, name, latitude, longitude, region_id) "
                    "values (:id, :code, :name, :lat, :lon, :region) "
                    "on conflict (id) do nothing"
                ),
                {
                    "id": station_id,
                    "code": code,
                    "name": f"Station {code}",
                    "lat": latitude,
                    "lon": longitude,
                    "region": region_id,
                },
            )
            for at, pm in readings:
                conn.execute(
                    text(
                        f"insert into {GOLD}.station_readings_gold "
                        "(station_id, date_localtime, pm2_5) values (:id, :at, :pm)"
                    ),
                    {"id": station_id, "at": at, "pm": pm},
                )
                if features:
                    conn.execute(
                        text(
                            f"insert into {GOLD}.station_inference_features "
                            "(station_id, date_utc, pm2_5) values (:id, :at, :pm)"
                        ),
                        {"id": station_id, "at": at, "pm": pm},
                    )
        return station_id

    def unpublish(self, code: str) -> None:
        """What DATA 07's reconciliation does for a station made private."""
        station_id = self.station_id(code)
        for relation in (
            "stations",
            "station_readings_gold",
            "station_inference_features",
        ):
            column = "id" if relation == "stations" else "station_id"
            self.execute(
                f"delete from {GOLD}.{relation} where {column} = :id",
                {"id": station_id},
            )

    def region_row(
        self, region_id: int, at: datetime, *, avg: float, max_: float
    ) -> None:
        self.execute(
            f"insert into {GOLD}.region_readings_gold "
            "(region_id, date_utc, pm2_5_region_avg, pm2_5_region_max) "
            "values (:r, :at, :avg, :max)",
            {"r": region_id, "at": at, "avg": avg, "max": max_},
        )

    def clear_gold(self) -> None:
        for relation in (
            "stations",
            "station_readings_gold",
            "station_inference_features",
            "region_readings_gold",
        ):
            self.execute(f"delete from {GOLD}.{relation}")


# ---------------------------------------------------------------------------
# dbt singular tests outside dbt
# ---------------------------------------------------------------------------


class _CompilerError(Exception):
    pass


class RenderedTest:
    def __init__(self, sql: str, config: dict[str, Any]) -> None:
        self.sql = sql
        self.config = config

    @property
    def severity(self) -> str:
        return str(self.config.get("severity", "error")).lower()


def render_dbt_test(
    name: str,
    *,
    dbt_vars: dict[str, Any] | None = None,
    env: dict[str, str] | None = None,
) -> RenderedTest:
    """Render one singular test the way dbt would, against the harness."""
    import jinja2

    dbt_vars = dict(dbt_vars or {})
    env = dict(env or {})
    config: dict[str, Any] = {}

    def var(key: str, default: Any = None) -> Any:
        return dbt_vars.get(key, default)

    def env_var(key: str, default: str | None = None) -> str | None:
        return env.get(key, default)

    def ref(model: str) -> str:
        return f"{GOLD}.{model}"

    def source(source_name: str, table: str) -> str:
        return f"{source_name}.{table}"

    def config_fn(**kwargs: Any) -> str:
        config.update(kwargs)
        return ""

    def raise_compiler_error(message: str) -> None:
        raise _CompilerError(message)

    environment = jinja2.Environment(extensions=["jinja2.ext.do"])
    context = {
        "var": var,
        "env_var": env_var,
        "ref": ref,
        "source": source,
        "config": config_fn,
        "execute": True,
        "modules": types.SimpleNamespace(re=re),
        "exceptions": types.SimpleNamespace(raise_compiler_error=raise_compiler_error),
    }
    environment.globals.update(context)
    macros = environment.from_string(DBT_MACROS.read_text(encoding="utf-8")).module
    for attribute in dir(macros):
        if attribute.startswith("publication_integrity_"):
            environment.globals[attribute] = getattr(macros, attribute)
    sql_path = DBT_TESTS_DIR / f"{name}.sql"
    sql = environment.from_string(sql_path.read_text(encoding="utf-8")).render()
    return RenderedTest(sql, config)


def compiler_error() -> type[Exception]:
    return _CompilerError
