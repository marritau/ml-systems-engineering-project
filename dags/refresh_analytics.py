"""Recalculate SMS analytical marts every five minutes."""

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from airflow import DAG  # noqa: E402
from airflow.operators.python import PythonOperator  # noqa: E402
from airflow.utils.trigger_rule import TriggerRule  # noqa: E402

from analytics.refresh import (  # noqa: E402
    check_sources,
    check_staging,
    connect,
    fix_cutoff,
    mark_failed,
    publish,
    rebuild_staging,
)

DOC = """
## Аналитические витрины

1. Фиксирует `data_cutoff`.
2. Проверяет исходные таблицы. Ошибка останавливает расчёт.
3. Пересчитывает staging до этого среза.
4. Проверяет витрины: суммы, доли и пустые знаменатели.
5. В одной транзакции заменяет опубликованные строки и пишет `etl_runs.status=success`.

Повтор того же среза заменяет строки и не удваивает счётчики. Частично обновлённые
витрины не публикуются. Ручной Trigger доступен в UI.
"""


def _connection_call(action):
    connection = connect()
    try:
        result = action(connection)
        connection.commit()
        return result
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def _payload(context):
    payload = context["ti"].xcom_pull(task_ids="fix_cutoff")
    if not payload:
        raise RuntimeError("fix_cutoff did not return a run")
    return payload


def task_fix_cutoff(**_context):
    return _connection_call(fix_cutoff)


def task_check_sources(**context):
    payload = _payload(context)
    _connection_call(lambda connection: check_sources(connection, payload["data_cutoff"]))


def task_rebuild_staging(**context):
    payload = _payload(context)

    def action(connection):
        return rebuild_staging(connection, payload["run_id"], payload["data_cutoff"])

    return _connection_call(action)


def task_check_staging(**context):
    payload = _payload(context)
    _connection_call(lambda connection: check_staging(connection, payload["data_cutoff"]))


def task_publish(**context):
    payload = _payload(context)
    return _connection_call(lambda connection: publish(connection, payload["run_id"]))


def task_mark_failed(**context):
    if context["ti"].xcom_pull(task_ids="publish") is not None:
        return "published"
    payload = context["ti"].xcom_pull(task_ids="fix_cutoff")
    if not payload:
        return "no run"
    _connection_call(
        lambda connection: mark_failed(connection, payload["run_id"], "upstream task failed")
    )
    return "marked failed"


with DAG(
    dag_id="refresh_analytics",
    description="Quality checks and idempotent analytical marts",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 8, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=4),
    default_args={"retries": 0},
    doc_md=DOC,
    tags=["etl"],
) as dag:
    fix_cutoff_task = PythonOperator(task_id="fix_cutoff", python_callable=task_fix_cutoff)
    check_sources_task = PythonOperator(task_id="check_sources", python_callable=task_check_sources)
    rebuild_staging_task = PythonOperator(
        task_id="rebuild_staging", python_callable=task_rebuild_staging
    )
    check_staging_task = PythonOperator(task_id="check_staging", python_callable=task_check_staging)
    publish_task = PythonOperator(task_id="publish", python_callable=task_publish)
    mark_failed_task = PythonOperator(
        task_id="mark_failed",
        python_callable=task_mark_failed,
        trigger_rule=TriggerRule.ALL_DONE,
    )
    (
        fix_cutoff_task
        >> check_sources_task
        >> rebuild_staging_task
        >> check_staging_task
        >> publish_task
    )
    [
        fix_cutoff_task,
        check_sources_task,
        rebuild_staging_task,
        check_staging_task,
        publish_task,
    ] >> mark_failed_task
