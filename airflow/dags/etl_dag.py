import logging
from datetime import datetime, timedelta

from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.sensors.sql import SqlSensor

from airflow import DAG

CLICKHOUSE_CONN_ID = "clickhouse"


def on_failure_alert(context):
    ti = context["task_instance"]
    logging.error(
        f"[ALERT] Task '{ti.task_id}' в DAG '{ti.dag_id}' "
        f"окончательно упал (run_id={context['run_id']})."
    )


default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 12, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure_alert,
    "sla": timedelta(minutes=15),
}


with DAG(
    dag_id="etl_dag",
    default_args=default_args,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["incremental_load"],
) as dag:
    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            SELECT count()
            FROM staging.accidents_raw
            WHERE record_inserted_at > (
                SELECT max(raw_record_inserted_at)
                FROM storage.accidents_clean
            )
        """,
        mode="reschedule",
        poke_interval=30,
        timeout=60 * 5,
        soft_fail=True,
    )

    @task_group(group_id="load_group")
    def load_group():
        @task
        def get_max_raw_inserted_at() -> datetime:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)

            result = hook.get_first(
                """
                SELECT max(record_inserted_at)
                FROM staging.accidents_raw
                WHERE record_inserted_at > (
                    SELECT max(raw_record_inserted_at)
                    FROM storage.accidents_clean
                )
            """
            )

            return result[0]

        @task
        def load_valid_data(max_raw_time: datetime) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)

            max_target_time = hook.get_first(
                """
                SELECT max(raw_record_inserted_at)
                FROM storage.accidents_clean
            """
            )[0]

            param1 = max_target_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            param2 = max_raw_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

            rows_before = hook.get_first("SELECT count() FROM storage.accidents_clean")[
                0
            ]

            insert_sql = f"""
                INSERT INTO storage.accidents_clean
                (
                    id, source, severity, start_time, end_time,
                    start_lat, start_lng, end_lat, end_lng,
                    distance, description, street, city,
                    county, state, zipcode, country, timezone,
                    airport_code, weather_timestamp, temperature,
                    wind_chill, humidity, pressure, visibility,
                    wind_direction, wind_speed, precipitation,
                    weather_condition, amenity, bump, crossing,
                    give_way, junction, no_exit, railway,
                    roundabout, station, stop, traffic_calming,
                    traffic_signal, turning_loop, sunrise_sunset,
                    civil_twilight, nautical_twilight, astronomical_twilight,
                    raw_record_inserted_at
                )
                SELECT
                    id, source, severity, start_time, end_time,
                    start_lat, start_lng, end_lat, end_lng,
                    distance, description, street, city,
                    county, state, zipcode, country, timezone,
                    airport_code, weather_timestamp, temperature,
                    wind_chill, humidity, pressure, visibility,
                    wind_direction, wind_speed, precipitation,
                    weather_condition, amenity, bump, crossing,
                    give_way, junction, no_exit, railway,
                    roundabout, station, stop, traffic_calming,
                    traffic_signal, turning_loop, sunrise_sunset,
                    civil_twilight, nautical_twilight, astronomical_twilight,
                    '{param2}' AS raw_record_inserted_at
                FROM staging.accidents_valid_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """

            hook.run(insert_sql)

            rows_after = hook.get_first("SELECT count() FROM storage.accidents_clean")[
                0
            ]

            inserted_rows = rows_after - rows_before
            logging.info(f"Вставлено валидных записей: {inserted_rows}")

            return inserted_rows

        @task
        def load_error_data(max_raw_time: datetime) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)

            max_target_time = hook.get_first(
                """
                SELECT max(raw_record_inserted_at)
                FROM staging.accidents_errors
            """
            )[0]

            max_target_time = max_target_time or datetime(1970, 1, 1)

            param1 = max_target_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            param2 = max_raw_time.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

            rows_before = hook.get_first(
                "SELECT count() FROM staging.accidents_errors"
            )[0]

            insert_sql = f"""
                INSERT INTO staging.accidents_errors
                (
                    id, source, severity, start_time, end_time,
                    start_lat, start_lng, end_lat, end_lng,
                    distance, description, street, city,
                    county, state, zipcode, country, timezone,
                    airport_code, weather_timestamp, temperature,
                    wind_chill, humidity, pressure, visibility,
                    wind_direction, wind_speed, precipitation,
                    weather_condition, amenity, bump, crossing,
                    give_way, junction, no_exit, railway,
                    roundabout, station, stop, traffic_calming,
                    traffic_signal, turning_loop, sunrise_sunset,
                    civil_twilight, nautical_twilight, astronomical_twilight,
                    raw_record_inserted_at,
                    error_reason, partition, offset, topic, kafka_error, raw_message
                )
                SELECT
                    id, source, severity, start_time, end_time,
                    start_lat, start_lng, end_lat, end_lng,
                    distance, description, street, city,
                    county, state, zipcode, country, timezone,
                    airport_code, weather_timestamp, temperature,
                    wind_chill, humidity, pressure, visibility,
                    wind_direction, wind_speed, precipitation,
                    weather_condition, amenity, bump, crossing,
                    give_way, junction, no_exit, railway,
                    roundabout, station, stop, traffic_calming,
                    traffic_signal, turning_loop, sunrise_sunset,
                    civil_twilight, nautical_twilight, astronomical_twilight,
                    '{param2}' AS raw_record_inserted_at,
                    error_reason, partition, offset, topic, kafka_error, raw_message
                FROM staging.accidents_errors_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """

            hook.run(insert_sql)

            rows_after = hook.get_first("SELECT count() FROM staging.accidents_errors")[
                0
            ]

            inserted_errors = rows_after - rows_before
            logging.info(f"Вставлено ошибочных записей: {inserted_errors}")

            return inserted_errors

        max_raw_time = get_max_raw_inserted_at()

        valid = load_valid_data(max_raw_time)
        errors = load_error_data(max_raw_time)

        return {
            "valid": valid,
            "errors": errors,
            "max_raw_inserted_at": max_raw_time,
        }

    @task
    def check_results(valid_rows: int, error_rows: int) -> dict:
        summary = {
            "inserted_rows": valid_rows,
            "inserted_errors": error_rows,
        }
        logging.info(f"Итог загрузки: {summary}")
        return summary

    @task
    def notify(summary: dict):
        if summary["inserted_rows"] == 0 and summary["inserted_errors"] == 0:
            logging.warning("За этот запуск новых данных не было (inserted=0).")
        else:
            logging.info(f"Загрузка завершена успешно: {summary}")

    load_result = load_group()

    check_task = check_results(
        load_result["valid"],
        load_result["errors"],
    )

    notify_task = notify(check_task)

    wait_for_new_raw_data >> load_result["max_raw_inserted_at"]
    load_result["max_raw_inserted_at"] >> [
        load_result["valid"],
        load_result["errors"],
    ]

    [load_result["valid"], load_result["errors"]] >> check_task
    check_task >> notify_task
