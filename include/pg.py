"""
Connection helpers for the Postgres OLTP store and the warehouse target.

Connection details come from PG_*/GP_* environment variables (loaded from .env
by the Astro CLI, or set inline for host-side scripts). We do NOT use Airflow
Connections: this Airflow runtime downgrades a `postgres` conn type to `generic`
and drops the host/port/login fields, so env vars are simpler and reliable.

The warehouse can be plain Postgres (default) or Greenplum (optional compose
profile). Both speak the Postgres wire protocol, so one SQLAlchemy engine works
for either — only the host/port and one DDL clause differ.

`get_warehouse_engine()` picks the target from WAREHOUSE_TARGET:
    postgres   -> the Postgres instance (warehouse mart.* shares it) [default]
    greenplum  -> the Greenplum instance on :5433
"""

import os
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"


def _oltp_url_from_env() -> str:
    """Postgres URL from PG_* env vars. Credentials are fixed by the image (jwst)."""
    host = os.environ.get("PG_HOST", "localhost")
    port = os.environ.get("PG_PORT", "5432")
    return f"postgresql://jwst:jwst@{host}:{port}/jwst"


def _greenplum_url_from_env() -> str:
    """Greenplum URL — andruche/greenplum defaults: gpadmin / no pw / db postgres."""
    host = os.environ.get("GP_HOST", "localhost")
    port = os.environ.get("GP_PORT", "5433")
    return f"postgresql://gpadmin:@{host}:{port}/postgres"


def get_oltp_engine() -> Engine:
    """Engine for the Postgres OLTP store (raw.*).

    Driven by PG_* env vars. Inside Airflow these come from .env
    (PG_HOST=host.docker.internal); host-side scripts set PG_HOST=localhost.
    """
    return create_engine(_oltp_url_from_env(), future=True)


def warehouse_target() -> str:
    return os.environ.get("WAREHOUSE_TARGET", "postgres")


def is_greenplum() -> bool:
    return warehouse_target() == "greenplum"


def get_warehouse_engine() -> Engine:
    """Engine for the active warehouse target (Postgres by default)."""
    url = _greenplum_url_from_env() if is_greenplum() else _oltp_url_from_env()
    return create_engine(url, future=True)


def run_sql_file(engine: Engine, filename: str, *, distribution: bool = False) -> None:
    """Execute a .sql file from sql/, substituting the distribution dialect.

    {{DISTRIBUTION}}    -> "DISTRIBUTED BY (photo_id)" on Greenplum, "" otherwise
    {{DISTRIBUTION_DQ}} -> "DISTRIBUTED RANDOMLY" on Greenplum, "" otherwise
                           (dq_results has no natural distribution key)
    """
    sql = (SQL_DIR / filename).read_text()
    if distribution and is_greenplum():
        sql = sql.replace("{{DISTRIBUTION}}", "DISTRIBUTED BY (photo_id)")
        sql = sql.replace("{{DISTRIBUTION_DQ}}", "DISTRIBUTED RANDOMLY")
    else:
        sql = sql.replace("{{DISTRIBUTION}}", "").replace("{{DISTRIBUTION_DQ}}", "")

    # Strip line comments BEFORE splitting on ';'. A '--' comment can legally
    # contain a semicolon ("...directly; refreshed..."), which would otherwise
    # split mid-comment and produce a comment-only / broken statement. We keep
    # this simple: drop everything from '--' to end-of-line, then split. (These
    # scripts have no string literals containing '--' or ';', so this is safe.)
    no_comments = "\n".join(
        line.split("--", 1)[0] for line in sql.splitlines()
    )
    statements = [s.strip() for s in no_comments.split(";") if s.strip()]
    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))
