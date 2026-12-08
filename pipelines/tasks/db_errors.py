"""Database errors that are safe to log, alert on and show in Prefect.

Statements that bind station codes must never let the raw SQLAlchemy or DBAPI
error escape: ``str()`` of a SQLAlchemy error prints the bound parameters, and
the driver's message can quote the offending value (``invalid input syntax for
type bigint: "PRIV-X"``). A private station's code would then reach the Prefect
logs, the flow-failure alert and Slack.

``describe_database_error`` keeps only the error class, the SQLSTATE and the
names of the constraint and relation involved. ``sanitize_database_errors``
wraps a function so any database error it raises becomes a new exception with
that description, raised outside the ``except`` block: ``__cause__`` and
``__context__`` are both None, so no traceback chains back to the original.
"""

from __future__ import annotations

import functools
from collections.abc import Callable
from typing import ParamSpec, TypeVar

from sqlalchemy.exc import SQLAlchemyError

try:
    import psycopg
except Exception:  # noqa: BLE001
    DATABASE_ERRORS: tuple[type[BaseException], ...] = (SQLAlchemyError,)
else:
    DATABASE_ERRORS = (SQLAlchemyError, psycopg.Error)

P = ParamSpec("P")
R = TypeVar("R")


def describe_database_error(exc: BaseException) -> str:
    """Name the error without any value from the statement or its parameters.

    Accepts a SQLAlchemy error (described through the DBAPI error it wraps, if
    any) or a raw DBAPI error.
    """
    if isinstance(exc, SQLAlchemyError):
        original = getattr(exc, "orig", None)
        if original is None:
            return type(exc).__name__
    else:
        original = exc
    parts = [type(original).__name__]
    sqlstate = getattr(original, "sqlstate", None) or getattr(original, "pgcode", None)
    if sqlstate:
        parts.append(f"SQLSTATE {sqlstate}")
    diag = getattr(original, "diag", None)
    if diag is not None:
        constraint = getattr(diag, "constraint_name", None)
        schema = getattr(diag, "schema_name", None)
        table = getattr(diag, "table_name", None)
        if constraint:
            parts.append(f"constraint {constraint}")
        if table:
            parts.append(f"relation {schema + '.' if schema else ''}{table}")
    return ", ".join(str(part) for part in parts)


def sanitize_database_errors(
    error_class: type[Exception], message: str
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    """Re-raise database errors as ``error_class(f"{message}: <description>")``.

    The new exception is raised after the ``except`` block has ended, so it
    neither chains to the original error (``__cause__``) nor remembers it
    (``__context__``). Any other exception passes through untouched.
    """

    def decorator(func: Callable[P, R]) -> Callable[P, R]:
        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            description: str | None = None
            try:
                return func(*args, **kwargs)
            except DATABASE_ERRORS as exc:
                description = describe_database_error(exc)
            # Outside the except block on purpose; see the module docstring.
            raise error_class(f"{message}: {description}")

        return wrapper

    return decorator
