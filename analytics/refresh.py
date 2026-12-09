"""Run one analytical refresh against PostgreSQL.

The SQL functions own the calculation. This module opens the transaction
boundary: source checks, staging, mart checks and publication commit together.
A failed check rolls back and leaves the previous marts in place.
"""

import json
import logging
import os
from datetime import datetime, timezone
from uuid import uuid4

logger = logging.getLogger("analytics")


def connect(dsn=None):
    dsn = dsn or os.environ.get("DATABASE_URL")
    if not dsn:
        raise RuntimeError("DATABASE_URL is not set")
    try:
        import psycopg
    except ImportError:
        import psycopg2 as psycopg
    connection = psycopg.connect(dsn)
    connection.cursor().execute("SET TIME ZONE 'UTC'")
    return connection


def _execute(connection, sql, params=()):
    cursor = connection.cursor()
    cursor.execute(sql, params)
    return cursor


def require_schema(connection):
    row = _execute(
        connection,
        "SELECT to_regclass('public.etl_runs'), to_regclass('public.mart_hourly_predictions')",
    ).fetchone()
    if row[0] is None or row[1] is None:
        raise RuntimeError("analytics schema is missing; apply database/003_analytics.sql")


def fix_cutoff(connection, cutoff=None):
    require_schema(connection)
    cutoff = cutoff or datetime.now(timezone.utc)
    if cutoff.tzinfo is None:
        raise ValueError("data_cutoff must be timezone-aware")
    _execute(
        connection,
        """
        UPDATE etl_runs
        SET status = 'failed', completed_at = now(), error_message = 'stale run replaced'
        WHERE status = 'running' AND started_at < now() - interval '10 minutes'
        """,
    )
    active = _execute(
        connection, "SELECT count(*) FROM etl_runs WHERE status = 'running'"
    ).fetchone()[0]
    if active:
        raise RuntimeError("another analytics run is active")
    run_id = str(uuid4())
    _execute(
        connection,
        """
        INSERT INTO etl_runs (run_id, data_cutoff, started_at, status)
        VALUES (%s::uuid, %s, %s, 'running')
        """,
        (run_id, cutoff, cutoff),
    )
    return {"run_id": run_id, "data_cutoff": cutoff.isoformat()}


def check_sources(connection, cutoff):
    _execute(connection, "SELECT analytics_check_sources(%s::timestamptz)", (cutoff,)).fetchone()


def rebuild_staging(connection, run_id, cutoff):
    return _execute(
        connection,
        "SELECT analytics_rebuild_staging(%s::uuid, %s::timestamptz)",
        (run_id, cutoff),
    ).fetchone()[0]


def check_staging(connection, cutoff):
    _execute(connection, "SELECT analytics_check_staging(%s::timestamptz)", (cutoff,)).fetchone()


def publish(connection, run_id):
    return _execute(connection, "SELECT analytics_publish(%s::uuid)", (run_id,)).fetchone()[0]


def mark_failed(connection, run_id, message):
    _execute(
        connection, "SELECT analytics_mark_failed(%s::uuid, %s)", (run_id, message[:2000])
    ).fetchone()


def refresh_once(connection, cutoff=None):
    """Calculate and publish one slice. Repeating the same cutoff does not append rows."""
    payload = fix_cutoff(connection, cutoff)
    connection.commit()
    cutoff = datetime.fromisoformat(payload["data_cutoff"])
    try:
        check_sources(connection, cutoff)
        rebuild_staging(connection, payload["run_id"], cutoff)
        check_staging(connection, cutoff)
        row_count = publish(connection, payload["run_id"])
        connection.commit()
    except Exception as exc:
        connection.rollback()
        mark_failed(connection, payload["run_id"], str(exc))
        connection.commit()
        logger.error("analytics run %s failed: %s", payload["run_id"], exc)
        raise
    logger.info(
        "analytics run %s cutoff %s published %s rows",
        payload["run_id"],
        payload["data_cutoff"],
        row_count,
    )
    return {**payload, "row_count": row_count}


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    connection = connect()
    try:
        print(json.dumps(refresh_once(connection)))
    finally:
        connection.close()


if __name__ == "__main__":
    main()
