"""Controlled initial load of source publication policies (DATA 09).

Before ``ROUTING_MODE=enforce`` the four known sources must be public, from a
``publish_from`` earlier than any of their data, so the cutover changes
nothing anyone can see (product decision 2026-12-21). Privacy is then managed
per station in the respira-webapp Admin, where a station policy overrides its
sources. A source without a row stays private, so an unknown source keeps its
stations out of gold.

``respira_control.source_publication_policy`` is normally written by the
backend Admin (WEB 03, ``api/publication.py``). This load is the one other
writer, and it writes exactly what the Admin writes for the same change, so the
audit history reads the same whichever path made it:

* the policy row and its ``station_publication_policy_audit`` row are written
  in one transaction (``updated_at`` and ``changed_at`` both default to the
  transaction timestamp, so they agree);
* the audit row carries ``scope='source'``, the previous ``is_public`` and
  ``publish_from`` (null when there was no row), the new ones, the reason and
  the actor, and never an explicit ``id``;
* a target whose policy already says exactly what is asked (same
  ``is_public`` and ``publish_from``) is skipped without an audit row;
* an update sets ``updated_at`` itself (there is no update trigger).

On top of that, because it runs unattended next to the Admin:

* it refuses to change a policy that already exists with a different value
  (someone decided it in the Admin) unless ``force`` is set, and then the
  audit row records what was overwritten;
* every source must feed at least one station in ``station_catalog``, so a
  typo fails instead of loading a policy nothing reads;
* a dry run writes the policies inside the transaction, reads the effective
  outcome back from ``effective_station_policy`` and rolls everything back.
  It writes no audit row.

The pipeline user owns ``respira_control`` and therefore may write these
tables; the contract (docs/respira-control-contract.md) lists this load as the
documented exception to "written by the backend Admin". Source codes are not
sensitive and may be logged. Station codes never are: the report carries
counts of stations only.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from pipelines.tasks.db_errors import sanitize_database_errors

POLICY_TABLE = "respira_control.source_publication_policy"
AUDIT_TABLE = "respira_control.station_publication_policy_audit"
CATALOG_TABLE = "respira_control.station_catalog"
EFFECTIVE_POLICY_VIEW = "respira_control.effective_station_policy"

# Every source Respira publishes at cutover. Anything else stays private by
# the absence of a row.
INITIAL_PUBLIC_SOURCES: tuple[str, ...] = (
    "airelibre_airbyte",
    "fiuna_airbyte",
    "mades_open_airbyte",
    "respira_airbyte",
)
# Earlier than any reading of any of those sources, so no history disappears
# from gold when enforce starts applying publish_from.
DEFAULT_PUBLISH_FROM = datetime(2000, 1, 1, tzinfo=UTC)
DEFAULT_REASON = (
    "DATA 09 initial load: source public since before its first reading, so "
    "the routing cutover changes nothing visible. Station privacy is managed "
    "in the Admin."
)

ACTION_INSERT = "insert"
ACTION_UNCHANGED = "unchanged"
ACTION_OVERWRITE = "overwrite"
ACTION_CONFLICT = "conflict"

# Column sizes from 05_respira_control.sql.
SOURCE_CODE_MAX_LENGTH = 64
ACTOR_MAX_LENGTH = 254
_SOURCE_CODE = re.compile(r"[a-z0-9_]+")


class SourcePolicyLoadError(RuntimeError):
    """The load was refused; nothing was written."""


class SourcePolicyConflictError(SourcePolicyLoadError):
    """Existing policies differ from the requested ones and force was not set."""

    def __init__(self, result: SourcePolicyLoadResult) -> None:
        self.result = result
        codes = ", ".join(action.source_code for action in result.conflicts)
        super().__init__(
            "Source policy load refused: existing policies differ for "
            f"{codes}. They were probably set in the Admin; review them and "
            "rerun with force only if they must be replaced. Nothing was written."
        )


@dataclass(frozen=True)
class SourcePolicyAction:
    source_code: str
    action: str
    catalog_stations: int
    previous_is_public: bool | None = None
    previous_publish_from: datetime | None = None

    def describe(self, publish_from: datetime) -> str:
        current = (
            "no policy"
            if self.previous_is_public is None
            else _describe_policy(self.previous_is_public, self.previous_publish_from)
        )
        target = _describe_policy(True, publish_from)
        verbs = {
            ACTION_INSERT: f"insert {target}",
            ACTION_UNCHANGED: f"unchanged ({current})",
            ACTION_OVERWRITE: f"overwrite {current} with {target}",
            ACTION_CONFLICT: f"CONFLICT: is {current}, requested {target}",
        }
        return (
            f"{self.source_code}: {verbs[self.action]}; "
            f"feeds {self.catalog_stations} catalog station(s)"
        )


@dataclass(frozen=True)
class EffectiveCounts:
    """effective_station_policy summarised. Counts only, never codes."""

    stations: int
    public: int
    # Public with a publish_from still in the future: hidden until then.
    scheduled: int
    private_by_policy: int
    default_private: int

    def describe(self) -> str:
        return (
            f"stations={self.stations} public={self.public} "
            f"(scheduled={self.scheduled}) private_by_policy="
            f"{self.private_by_policy} default_private={self.default_private}"
        )


@dataclass(frozen=True)
class SourcePolicyLoadResult:
    dry_run: bool
    force: bool
    publish_from: datetime
    actions: tuple[SourcePolicyAction, ...]
    before: EffectiveCounts
    after: EffectiveCounts
    applied: bool = False

    @property
    def conflicts(self) -> tuple[SourcePolicyAction, ...]:
        return tuple(a for a in self.actions if a.action == ACTION_CONFLICT)

    @property
    def writes(self) -> tuple[SourcePolicyAction, ...]:
        return tuple(
            a for a in self.actions if a.action in (ACTION_INSERT, ACTION_OVERWRITE)
        )

    def report_lines(self) -> list[str]:
        mode = "dry run" if self.dry_run else "apply"
        lines = [
            f"mode: {mode}{' (force)' if self.force else ''}",
            f"publish_from: {self.publish_from.isoformat()}",
            f"sources to write: {len(self.writes)}, unchanged: "
            f"{sum(1 for a in self.actions if a.action == ACTION_UNCHANGED)}, "
            f"conflicts: {len(self.conflicts)}",
        ]
        lines += [f"  {a.describe(self.publish_from)}" for a in self.actions]
        lines.append(f"effective policy before: {self.before.describe()}")
        after_label = "would be" if self.dry_run or not self.applied else "is now"
        if self.conflicts and not self.force:
            after_label += " (conflicting sources left as they are)"
        lines.append(f"effective policy after {after_label}: {self.after.describe()}")
        if self.after.default_private:
            lines.append(
                f"  {self.after.default_private} station(s) stay private by default: "
                "some source of theirs has no policy. Run routing_cutover_check "
                "to see which of them are in gold today."
            )
        return lines


def _describe_policy(is_public: bool, publish_from: datetime | None) -> str:
    if not is_public:
        return "private"
    when = publish_from.isoformat() if publish_from is not None else "?"
    return f"public from {when}"


# --------------------------------------------------------------------------
# Input validation (no database)
# --------------------------------------------------------------------------


def parse_publish_from(value: str | datetime | None) -> datetime:
    """An aware datetime, from an ISO 8601 string or a datetime. None: default."""
    if value is None or value == "":
        return DEFAULT_PUBLISH_FROM
    if isinstance(value, datetime):
        moment = value
    else:
        try:
            moment = datetime.fromisoformat(str(value).strip())
        except ValueError as exc:
            raise SourcePolicyLoadError(
                f"publish_from {value!r} is not an ISO 8601 timestamp."
            ) from exc
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise SourcePolicyLoadError(
            "publish_from needs an explicit UTC offset, e.g. 2000-01-01T00:00:00+00:00."
        )
    return moment


def normalize_source_codes(source_codes: Iterable[str] | None) -> tuple[str, ...]:
    codes = (
        INITIAL_PUBLIC_SOURCES
        if source_codes is None
        else tuple(str(code).strip() for code in source_codes)
    )
    if not codes:
        raise SourcePolicyLoadError("No source codes given.")
    problems = [
        repr(code)
        for code in codes
        if not code
        or len(code) > SOURCE_CODE_MAX_LENGTH
        or not _SOURCE_CODE.fullmatch(code)
    ]
    if problems:
        raise SourcePolicyLoadError(
            "Invalid source code(s): "
            + ", ".join(problems)
            + f" (lower-case letters, digits and _; at most {SOURCE_CODE_MAX_LENGTH})."
        )
    duplicated = sorted({code for code in codes if codes.count(code) > 1})
    if duplicated:
        raise SourcePolicyLoadError(
            f"Repeated source code(s): {', '.join(duplicated)}."
        )
    return tuple(sorted(codes))


def validate_request(
    *,
    source_codes: Iterable[str] | None,
    publish_from: str | datetime | None,
    reason: str | None,
    actor: str | None,
    now: datetime | None = None,
) -> tuple[tuple[str, ...], datetime, str, str]:
    codes = normalize_source_codes(source_codes)
    moment = parse_publish_from(publish_from)
    if moment > (now or datetime.now(UTC)):
        raise SourcePolicyLoadError(
            "publish_from is in the future: every station of these sources would "
            "disappear from gold until then. Schedule a later publication per "
            "station in the Admin instead."
        )
    clean_reason = (reason if reason is not None else DEFAULT_REASON).strip()
    if not clean_reason:
        raise SourcePolicyLoadError("A reason is required for every policy change.")
    clean_actor = (actor or "").strip()
    if not clean_actor:
        raise SourcePolicyLoadError(
            "actor is required: the email of the person running the load. It is "
            "recorded as updated_by and in the audit, like an Admin change."
        )
    if len(clean_actor) > ACTOR_MAX_LENGTH:
        raise SourcePolicyLoadError(
            f"actor is longer than {ACTOR_MAX_LENGTH} characters."
        )
    return codes, moment, clean_reason, clean_actor


def plan_actions(
    codes: Sequence[str],
    catalog_stations: dict[str, int],
    existing: dict[str, tuple[bool, datetime | None]],
    *,
    publish_from: datetime,
    force: bool,
) -> tuple[SourcePolicyAction, ...]:
    """Decide what to do per source. Pure, no database."""
    actions: list[SourcePolicyAction] = []
    for code in codes:
        stations = catalog_stations.get(code, 0)
        current = existing.get(code)
        if current is None:
            actions.append(SourcePolicyAction(code, ACTION_INSERT, stations))
            continue
        is_public, current_from = current
        if is_public and current_from == publish_from:
            action = ACTION_UNCHANGED
        elif force:
            action = ACTION_OVERWRITE
        else:
            action = ACTION_CONFLICT
        actions.append(
            SourcePolicyAction(
                code,
                action,
                stations,
                previous_is_public=is_public,
                previous_publish_from=current_from,
            )
        )
    return tuple(actions)


# --------------------------------------------------------------------------
# Database
# --------------------------------------------------------------------------

# SHARE ROW EXCLUSIVE conflicts with itself and with every writer but not with
# readers: an Admin save waits for this transaction instead of interleaving
# with it, while the API and the view keep answering.
_LOCK_POLICIES = text(f"lock table {POLICY_TABLE} in share row exclusive mode")

_CATALOG_SIZE = text(f"select count(*) from {CATALOG_TABLE}")

_CATALOG_STATIONS_PER_SOURCE = text(
    f"""
    select requested.source_code, count(catalog.station_code) as stations
    from unnest(cast(:codes as text[])) as requested(source_code)
    left join {CATALOG_TABLE} as catalog
        on requested.source_code = any(catalog.source_codes)
    group by requested.source_code
    """
)

_EXISTING_POLICIES = text(
    f"""
    select source_code, is_public, publish_from
    from {POLICY_TABLE}
    where source_code = any(cast(:codes as text[]))
    """
)

_EFFECTIVE_COUNTS = text(
    f"""
    select
        count(*) as stations,
        count(*) filter (where is_public) as public,
        count(*) filter (where is_public and publish_from > now()) as scheduled,
        count(*) filter (
            where not is_public and decision_source <> 'default'
        ) as private_by_policy,
        count(*) filter (where decision_source = 'default') as default_private
    from {EFFECTIVE_POLICY_VIEW}
    """
)

# updated_at is left to its default (the transaction timestamp), exactly as the
# Admin's create() leaves it.
_INSERT_POLICY = text(
    f"""
    insert into {POLICY_TABLE}
        (source_code, is_public, publish_from, reason, updated_by)
    values (:source_code, true, :publish_from, :reason, :actor)
    """
)

# The Admin sets updated_at = TransactionNow(), i.e. current_timestamp.
_UPDATE_POLICY = text(
    f"""
    update {POLICY_TABLE}
    set is_public = true,
        publish_from = :publish_from,
        reason = :reason,
        updated_by = :actor,
        updated_at = current_timestamp
    where source_code = :source_code
    """
)

# Never an explicit id: the identity column assigns it (see the contract).
_INSERT_AUDIT = text(
    f"""
    insert into {AUDIT_TABLE} (
        scope, target_code,
        previous_is_public, previous_publish_from,
        new_is_public, new_publish_from,
        reason, actor
    )
    values (
        'source', :source_code,
        :previous_is_public, :previous_publish_from,
        true, :publish_from,
        :reason, :actor
    )
    """
)

_database_errors = sanitize_database_errors(
    SourcePolicyLoadError, "Source policy load failed in the database"
)


def _effective_counts(connection: Connection) -> EffectiveCounts:
    row = connection.execute(_EFFECTIVE_COUNTS).mappings().one()
    return EffectiveCounts(
        stations=int(row["stations"]),
        public=int(row["public"]),
        scheduled=int(row["scheduled"]),
        private_by_policy=int(row["private_by_policy"]),
        default_private=int(row["default_private"]),
    )


def _write(
    connection: Connection,
    actions: Sequence[SourcePolicyAction],
    *,
    publish_from: datetime,
    reason: str,
    actor: str,
    audit: bool,
) -> None:
    for action in actions:
        params = {
            "source_code": action.source_code,
            "publish_from": publish_from,
            "reason": reason,
            "actor": actor,
        }
        if action.action == ACTION_INSERT:
            connection.execute(_INSERT_POLICY, params)
        elif action.action == ACTION_OVERWRITE:
            connection.execute(_UPDATE_POLICY, params)
        else:
            continue
        if audit:
            connection.execute(
                _INSERT_AUDIT,
                {
                    **params,
                    "previous_is_public": action.previous_is_public,
                    # The Admin keeps no date on a private policy; neither
                    # does the audit of one.
                    "previous_publish_from": (
                        action.previous_publish_from
                        if action.previous_is_public
                        else None
                    ),
                },
            )


@_database_errors
def load_source_policies_on_connection(
    connection: Connection,
    *,
    source_codes: Sequence[str],
    publish_from: datetime,
    reason: str,
    actor: str,
    dry_run: bool,
    force: bool,
) -> SourcePolicyLoadResult:
    """Plan and (unless dry_run) write, inside the caller's transaction.

    The caller commits on success and rolls back on a dry run or an error.
    Raises before writing anything when a source feeds no catalog station or
    when an existing policy differs and force is not set (the dry run reports
    conflicts instead of raising, so the operator sees the whole picture).
    """
    connection.execute(_LOCK_POLICIES)

    if not connection.execute(_CATALOG_SIZE).scalar_one():
        raise SourcePolicyLoadError(
            "respira_control.station_catalog is empty: run "
            "project-pipeline-respira_gold once so the catalog is synced, then "
            "retry. Nothing was written."
        )
    catalog_stations = {
        row["source_code"]: int(row["stations"])
        for row in connection.execute(
            _CATALOG_STATIONS_PER_SOURCE, {"codes": list(source_codes)}
        ).mappings()
    }
    unknown = [code for code in source_codes if not catalog_stations.get(code)]
    if unknown:
        raise SourcePolicyLoadError(
            "Source code(s) not found in respira_control.station_catalog: "
            f"{', '.join(unknown)}. No catalog station is fed by them, so a "
            "policy would have no effect; check the spelling against "
            "dim_data_sources.name. Nothing was written."
        )

    existing = {
        row["source_code"]: (bool(row["is_public"]), row["publish_from"])
        for row in connection.execute(
            _EXISTING_POLICIES, {"codes": list(source_codes)}
        ).mappings()
    }
    actions = plan_actions(
        source_codes,
        catalog_stations,
        existing,
        publish_from=publish_from,
        force=force,
    )
    before = _effective_counts(connection)

    has_conflicts = any(a.action == ACTION_CONFLICT for a in actions)
    if has_conflicts and not dry_run:
        raise SourcePolicyConflictError(
            SourcePolicyLoadResult(
                dry_run=dry_run,
                force=force,
                publish_from=publish_from,
                actions=actions,
                before=before,
                after=before,
            )
        )

    _write(
        connection,
        actions,
        publish_from=publish_from,
        reason=reason,
        actor=actor,
        audit=not dry_run,
    )
    after = _effective_counts(connection)
    return SourcePolicyLoadResult(
        dry_run=dry_run,
        force=force,
        publish_from=publish_from,
        actions=actions,
        before=before,
        after=after,
        applied=not dry_run,
    )


def load_source_policies(
    engine: Engine,
    *,
    actor: str,
    source_codes: Iterable[str] | None = None,
    publish_from: str | datetime | None = None,
    reason: str | None = None,
    dry_run: bool = True,
    force: bool = False,
) -> SourcePolicyLoadResult:
    """Validate, then plan and apply (or preview) in one transaction.

    A dry run always rolls back; so does any error. When applying, conflicts
    raise SourcePolicyConflictError before any write. A dry run returns them
    in the result (``result.conflicts``) so the whole plan can be reported;
    the flow then fails the dry run too, because the apply would be refused.
    """
    codes, moment, clean_reason, clean_actor = validate_request(
        source_codes=source_codes,
        publish_from=publish_from,
        reason=reason,
        actor=actor,
    )
    with engine.connect() as connection:
        transaction = connection.begin()
        try:
            result = load_source_policies_on_connection(
                connection,
                source_codes=codes,
                publish_from=moment,
                reason=clean_reason,
                actor=clean_actor,
                dry_run=dry_run,
                force=force,
            )
        except BaseException:
            transaction.rollback()
            raise
        if dry_run:
            transaction.rollback()
        else:
            transaction.commit()
    return result
