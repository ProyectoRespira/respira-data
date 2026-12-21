from __future__ import annotations

from pipelines.compat import flow, get_run_logger
from pipelines.config.projects import list_project_configs
from pipelines.config.settings import get_settings
from pipelines.tasks.db import (
    ensure_backend_migration_reads,
    ensure_ops_audit_tables,
    ensure_project_inference_tables,
    ensure_respira_control,
    ensure_respira_control_views,
    ensure_respira_gold_backend_grants,
    ensure_station_overrides_table,
    ensure_station_registry_seed_table,
    get_engine,
    validate_backend_roles,
)


@flow(name="warehouse_bootstrap")
def warehouse_bootstrap() -> None:
    logger = get_run_logger()
    settings = get_settings()
    # Both role names are interpolated into GRANTs. Check them before any DDL
    # runs, so a bad setting cannot leave the warehouse half bootstrapped.
    validate_backend_roles(
        settings.BACKEND_DB_ROLE,
        settings.BACKEND_PRIVATE_DB_ROLE,
        settings.BACKEND_MIGRATION_DB_ROLE,
    )
    engine = get_engine(settings)

    try:
        logger.info("Ensuring ops audit tables")
        ensure_ops_audit_tables(engine, strict=True)

        for project in list_project_configs():
            logger.info(
                "Ensuring inference tables for project_code=%s", project.project_code
            )
            ensure_project_inference_tables(engine, project)

        # Read by int_station_status_overrides through the respira_webapp dbt
        # source, and written by the respira-webapp backoffice. Provisioned
        # here because this pipeline depends on it at runtime; a failure raises
        # rather than warns, so the flow cannot report success while leaving
        # the pipeline pointed at a missing relation.
        logger.info("Ensuring respira_gold.station_overrides")
        ensure_station_overrides_table(engine, backend_role=settings.BACKEND_DB_ROLE)

        # Station identity, publication policies and routing snapshots, shared
        # with the respira-webapp backend, plus the respira_private schema and
        # the grants that keep the public credential out of it. Strict for the
        # same reason as station_overrides.
        logger.info("Ensuring respira_control and respira_private")
        ensure_respira_control(
            engine,
            backend_role=settings.BACKEND_DB_ROLE,
            backend_private_role=settings.BACKEND_PRIVATE_DB_ROLE,
        )

        # The views select from the respira_control tables, so this must stay
        # after ensure_respira_control, which creates them. Fails
        # loudly for the same reason as station_overrides: the pipeline and the
        # backend both resolve publication through effective_station_policy.
        logger.info("Ensuring respira_control views")
        ensure_respira_control_views(engine, backend_role=settings.BACKEND_DB_ROLE)

        # The backend reads only the serving relations of respira_gold, never
        # the internal views that cover private stations. After the inference
        # tables and station_overrides, which it grants on or leaves alone.
        logger.info("Ensuring respira_gold backend grants")
        ensure_respira_gold_backend_grants(
            engine, backend_role=settings.BACKEND_DB_ROLE
        )

        # Marker the one-off initial load writes; the registry sync refuses to
        # assign ids without it. Needs the respira_control schema.
        logger.info("Ensuring respira_control.station_id_registry_seed")
        ensure_station_registry_seed_table(engine)

        # The webapp's migration role reads respira_gold.stations and the
        # station registry for its station_code cutover gate, and nothing
        # else. After respira_control, whose registry it grants on.
        logger.info("Ensuring the webapp migration role's reads")
        ensure_backend_migration_reads(
            engine, migration_role=settings.BACKEND_MIGRATION_DB_ROLE
        )
    finally:
        engine.dispose()


if __name__ == "__main__":
    warehouse_bootstrap()
