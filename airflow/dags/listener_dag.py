import logging
from datetime import datetime

from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from utils.microbatch import ConsumeFromTopicWithTimeoutOperator

from airflow import DAG

KAFKA_CONN_ID = "kafka"
TOPIC = "data_stream"


def any_message_exists(message):
    val = message.value()
    if val:
        logging.info(
            f"Получен сигнал из Kafka: partition={message.partition()}, offset={message.offset()}"
        )
        return True
    return False


def ignore_message(message):
    # Заглушка для дренирования очереди: просто читаем и ничего не делаем
    pass


with DAG(
    dag_id="listener_dag",
    start_date=datetime(2026, 12, 1),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["incremental_load", "kafka_listener"],
) as dag:
    wait_for_signal = AwaitMessageSensor(
        task_id="wait_for_signal",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC],
        apply_function="listener_dag.any_message_exists",
        commit_offset=False,
    )

    drain_queue = ConsumeFromTopicWithTimeoutOperator(
        task_id="drain_message_batch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC],
        apply_function="listener_dag.ignore_message",
        commit_cadence="end_of_operator",
        max_batch_size=1000,
        max_messages=10000,  # Максимум сообщений за один проход
        max_wait_seconds=30,  # Максимум время до завершения задачи
        poll_timeout=1.0,  # Сколько секунд ждать новых сообщений перед завершением задачи
    )

    # 3. Запускаем целевой расчет один раз на всю пачку
    trigger_etl = TriggerDagRunOperator(
        task_id="run_target_etl",
        trigger_dag_id="etl_dag",
        wait_for_completion=True,
        poke_interval=10,
    )

    wait_for_signal >> drain_queue >> trigger_etl
