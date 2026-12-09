"""Formulas and idempotent ETL contracts. SQL execution is opt-in."""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from analytics.formulas import hourly_predictions, review_quality, text_features

ROOT = Path(__file__).resolve().parents[1]
UTC = timezone.utc
CUTOFF = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)


def _row(**overrides):
    row = {
        "submitted_at": datetime(2026, 12, 8, 10, 0, tzinfo=UTC),
        "predicted_at": datetime(2026, 12, 8, 10, 0, 1, tzinfo=UTC),
        "label": "ham",
        "corrected_label": None,
        "feedback_updated_at": None,
        "processing_ms": 10.0,
        "model_version": "v1",
        "text": "see you",
    }
    row.update(overrides)
    return row


def example_rows():
    return [
        _row(
            submitted_at=datetime(2026, 12, 8, 10, 0, tzinfo=UTC),
            predicted_at=datetime(2026, 12, 8, 10, 0, 1, tzinfo=UTC),
            label="spam",
            corrected_label="spam",
            feedback_updated_at=datetime(2026, 12, 8, 10, 5, tzinfo=UTC),
            processing_ms=10.0,
            text="win cash now",
        ),
        _row(
            submitted_at=datetime(2026, 12, 8, 10, 10, tzinfo=UTC),
            predicted_at=datetime(2026, 12, 8, 10, 10, 2, tzinfo=UTC),
            label="spam",
            corrected_label="ham",
            feedback_updated_at=datetime(2026, 12, 8, 10, 20, tzinfo=UTC),
            processing_ms=30.0,
            text="hello 123",
        ),
        _row(
            submitted_at=datetime(2026, 12, 8, 10, 20, tzinfo=UTC),
            predicted_at=datetime(2026, 12, 8, 10, 20, 1, tzinfo=UTC),
            label="ham",
            processing_ms=20.0,
            text="see you",
        ),
        _row(
            submitted_at=datetime(2026, 12, 8, 11, 0, tzinfo=UTC),
            predicted_at=datetime(2026, 12, 8, 11, 0, 5, tzinfo=UTC),
            label="ham",
            corrected_label="spam",
            feedback_updated_at=datetime(2026, 12, 8, 11, 10, tzinfo=UTC),
            processing_ms=40.0,
            text="http://bad.example",
        ),
        _row(
            submitted_at=datetime(2026, 12, 8, 11, 30, tzinfo=UTC),
            predicted_at=datetime(2026, 12, 8, 12, 30, tzinfo=UTC),
            label="spam",
            processing_ms=5.0,
            text="late prize",
        ),
    ]


def test_hourly_example_matches_hand_calculation():
    rows = hourly_predictions(example_rows(), CUTOFF)
    assert [
        (row["hour_utc"].hour, row["prediction_count"], row["flagged_count"]) for row in rows
    ] == [
        (10, 3, 2),
        (11, 1, 0),
    ]
    hour_10, hour_11 = rows
    assert hour_10["flagged_share"] == pytest.approx(2 / 3)
    assert hour_10["latency_avg_ms"] == 20
    assert hour_10["latency_p50_ms"] == 20
    assert hour_10["latency_p95_ms"] == 29
    assert hour_10["e2e_avg_ms"] == pytest.approx(4000 / 3)
    assert hour_11["flagged_share"] == 0
    assert hour_11["latency_p50_ms"] == 40
    assert hour_11["e2e_avg_ms"] == 5000


def test_quality_example_and_null_denominator():
    quality = review_quality(example_rows(), CUTOFF)
    assert len(quality) == 1
    row = quality[0]
    assert row["prediction_count"] == 4
    assert row["labeled_count"] == 3
    assert (row["tp"], row["fp"], row["tn"], row["fn"]) == (1, 1, 0, 1)
    assert row["precision"] == 0.5
    assert row["recall"] == 0.5
    assert row["feedback_coverage"] == 0.75
    assert row["period_end"] - row["period_start"] == timedelta(days=1)

    unlabeled = review_quality([_row(label="spam")], CUTOFF)
    assert unlabeled[0]["precision"] is None
    assert unlabeled[0]["recall"] is None
    assert unlabeled[0]["feedback_coverage"] == 0


def test_feedback_after_cutoff_is_excluded_and_same_cutoff_is_stable():
    late_feedback = _row(
        label="spam",
        corrected_label="spam",
        feedback_updated_at=CUTOFF + timedelta(minutes=5),
    )
    hidden = review_quality([late_feedback], CUTOFF)[0]
    assert hidden["labeled_count"] == 0
    assert hidden["precision"] is None
    visible = review_quality([late_feedback], CUTOFF + timedelta(hours=1))[0]
    assert visible["precision"] == 1
    assert visible["recall"] == 1

    assert hourly_predictions(example_rows(), CUTOFF) == hourly_predictions(example_rows(), CUTOFF)
    later = hourly_predictions(example_rows(), CUTOFF + timedelta(hours=1))
    assert sum(row["prediction_count"] for row in later) == 5


def test_model_versions_are_not_mixed():
    rows = [
        _row(label="spam", corrected_label="spam", feedback_updated_at=CUTOFF, model_version="v1"),
        _row(label="spam", corrected_label="ham", feedback_updated_at=CUTOFF, model_version="v2"),
    ]
    quality = {row["model_version"]: row for row in review_quality(rows, CUTOFF)}
    assert quality["v1"]["precision"] == 1
    assert quality["v2"]["precision"] == 0
    assert quality["v1"]["tp"] == 1
    assert quality["v2"]["fp"] == 1


def test_text_features_match_hand_calculation():
    features = text_features(example_rows(), CUTOFF)
    hour_10, hour_11 = features
    assert hour_10["message_count"] == 3
    assert hour_10["avg_char_length"] == pytest.approx(28 / 3)
    assert hour_10["digit_share"] == pytest.approx(3 / 28)
    assert hour_10["url_like_count"] == 0
    assert hour_11["avg_char_length"] == 18
    assert hour_11["digit_share"] == 0
    assert hour_11["url_like_count"] == 1


def test_sql_replaces_rows_and_stops_on_named_checks():
    sql = (ROOT / "database/003_analytics.sql").read_text(encoding="utf-8")
    for table in (
        "mart_hourly_predictions",
        "mart_review_quality",
        "mart_hourly_text_features",
        "mart_queue_snapshot",
    ):
        assert f"DELETE FROM {table};" in sql
    assert "predicted_at <= p_cutoff" in sql
    assert "f.updated_at <= p_cutoff" in sql
    assert "THEN NULL" in sql
    assert "completed_without_prediction" in sql
    assert "data quality failed" in sql
    assert "mart quality failed" in sql
    assert "INSERT INTO etl_runs" not in sql


def test_dag_is_scheduled_once_and_blocks_publish_after_a_failed_check():
    text = (ROOT / "dags/refresh_analytics.py").read_text(encoding="utf-8")
    compact = "".join(text.split())
    assert 'schedule="*/5 * * * *"' in text
    assert "max_active_runs=1" in text
    assert "catchup=False" in text
    assert (
        "fix_cutoff_task>>check_sources_task>>rebuild_staging_task>>check_staging_task>>publish_task"
        in compact
    )
    assert "TriggerRule.ALL_DONE" in text


def test_compose_extends_the_shared_file_with_airflow():
    text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    for service in ("db-migrate:", "airflow-init:", "airflow-webserver:", "airflow-scheduler:"):
        assert f"  {service}" in text
    assert "003_analytics.sql" in text
    assert "DAGS_ARE_PAUSED_AT_CREATION" in text
    assert 'ports: ["127.0.0.1:8080:8080"]' in text
    assert text.count("docker-compose") == 0


@pytest.mark.skipif(os.environ.get("SMS_INTEGRATION") != "1", reason="Requires Compose PostgreSQL")
def test_repeat_cutoff_does_not_duplicate_sql_marts():
    import subprocess

    from analytics.refresh import connect, refresh_once

    subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "postgres",
            "psql",
            "-U",
            "sms",
            "-d",
            "sms",
            "-v",
            "ON_ERROR_STOP=1",
            "-f",
            "/docker-entrypoint-initdb.d/003_analytics.sql",
        ],
        check=True,
        cwd=ROOT,
    )
    cutoff = datetime.now(UTC)
    connection = connect(
        os.environ.get(
            "SMS_TEST_DATABASE_URL", "postgresql://sms:sms_local_password@localhost:5433/sms"
        )
    )
    try:
        first = refresh_once(connection, cutoff)
        second = refresh_once(connection, cutoff)
        cursor = connection.cursor()
        cursor.execute(
            """
            SELECT count(*) FROM (
              SELECT hour_utc, model_version FROM mart_hourly_predictions
              GROUP BY 1, 2 HAVING count(*) > 1
            ) duplicates
            """
        )
        assert cursor.fetchone()[0] == 0
        assert first["row_count"] == second["row_count"]
        cursor.execute(
            "SELECT count(*) FROM etl_runs WHERE status = 'success' AND data_cutoff = %s",
            (cutoff,),
        )
        assert cursor.fetchone()[0] == 2
    finally:
        connection.close()
