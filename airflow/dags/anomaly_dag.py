import json
import logging
from datetime import datetime, timedelta

from airflow.decorators import task
from airflow.exceptions import AirflowException
from airflow.operators.python import get_current_context
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.http.sensors.http import HttpSensor

from airflow import DAG

CLICKHOUSE_CONN_ID = "clickhouse"
ANOMALY_API_CONN_ID = "detector"

MODEL_NAME = "accidents"
BATCH_SIZE = 10000


def on_failure_alert(context):
    ti = context["task_instance"]
    logging.error(
        f"[ALERT] Task '{ti.task_id}' в DAG '{ti.dag_id}' "
        f"окончательно упал (run_id={context['run_id']})."
    )


def check_score_status(response):
    result = response.json()
    status = result.get("status")

    if status == "success":
        return True

    if status == "failure":
        raise AirflowException(f"Scoring task failed: {result}")

    return False


default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 12, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure_alert,
    "sla": timedelta(minutes=60),
}


with DAG(
    dag_id="anomaly_dag",
    default_args=default_args,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["anomaly_detection", "isolation_forest"],
) as dag:
    wait_for_new_data = SqlSensor(
        task_id="wait_for_new_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            SELECT count()
            FROM storage.accidents_clean
            WHERE raw_record_inserted_at > (
                SELECT max(raw_record_inserted_at)
                FROM storage.accidents_anomalies
            )
        """,
        mode="reschedule",
        poke_interval=30,
        timeout=60 * 5,
        soft_fail=True,
    )

    @task
    def get_scoring_window() -> dict:
        hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)

        max_clean_time = hook.get_first(
            """
                SELECT max(raw_record_inserted_at)
                FROM storage.accidents_clean
            """
        )[0]

        max_anomaly_time = hook.get_first(
            """
                SELECT max(raw_record_inserted_at)
                FROM storage.accidents_anomalies
            """
        )[0]

        inserted_start = max_anomaly_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        inserted_end = max_clean_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

        window = {
            "inserted_start": inserted_start,
            "inserted_end": inserted_end,
        }

        logging.info(f"Окно скоринга: {window}")

        return window

    @task
    def submit_scoring(window: dict) -> dict:
        hook = HttpHook(
            method="POST",
            http_conn_id=ANOMALY_API_CONN_ID,
        )

        payload = {
            "name": MODEL_NAME,
            "batch_size": BATCH_SIZE,
            "where": (
                "raw_record_inserted_at > "
                "toDateTime64(:start, 3, 'Europe/Moscow') "
                "AND raw_record_inserted_at <= "
                "toDateTime64(:end, 3, 'Europe/Moscow')"
            ),
            "where_params": {
                "start": window["inserted_start"],
                "end": window["inserted_end"],
            },
        }

        logging.info(f"Отправка запроса на скоринг: {payload}")

        response = hook.run(
            endpoint="/models/score",
            data=json.dumps(payload),
            headers={
                "Content-Type": "application/json",
            },
        )

        result = response.json()

        task_id = result.get("task_id")

        if not task_id:
            raise AirflowException(f"Сервис не вернул task_id: {result}")

        logging.info(f"Scoring task создана: {result}")

        return {
            "task_id": task_id,
            "status": result.get("status"),
        }

    wait_for_scoring = HttpSensor(
        task_id="wait_for_scoring",
        http_conn_id=ANOMALY_API_CONN_ID,
        endpoint=("score/{{ ti.xcom_pull(task_ids='submit_scoring')['task_id'] }}"),
        method="GET",
        response_check=check_score_status,
        mode="reschedule",
        poke_interval=15,
        timeout=60 * 20,
        headers={
            "Content-Type": "application/json",
        },
    )

    @task
    def get_scoring_result() -> int:
        context = get_current_context()
        task_id = context["ti"].xcom_pull(task_ids="submit_scoring")["task_id"]

        hook = HttpHook(
            method="GET",
            http_conn_id=ANOMALY_API_CONN_ID,
        )

        response = hook.run(
            endpoint=f"/score/{task_id}",
            headers={
                "Accept": "application/json",
            },
        )

        result = response.json()

        if result.get("status") != "success":
            raise AirflowException(f"Скоринг не завершился успешно: {result}")

        processed_rows = result.get("processed_rows")

        if processed_rows is None:
            raise AirflowException(f"В ответе отсутствует processed_rows: {result}")

        logging.info(f"Scoring task завершена: {result}")

        return int(processed_rows)

    @task
    def check_results(processed_rows: int) -> dict:
        summary = {
            "processed_rows": processed_rows,
        }

        logging.info(f"Итог скоринга: {summary}")

        return summary

    @task
    def notify(summary: dict):
        if summary["processed_rows"] == 0:
            logging.warning("Скоринг завершён, но обработанных записей нет.")
        else:
            logging.info(f"Скоринг завершён успешно: {summary}")

    scoring_window = get_scoring_window()

    scoring_task = submit_scoring(scoring_window)

    processed_rows = get_scoring_result()

    summary = check_results(processed_rows)

    notification = notify(summary)

    wait_for_new_data >> scoring_window >> scoring_task
    scoring_task >> wait_for_scoring >> processed_rows
    processed_rows >> summary >> notification
