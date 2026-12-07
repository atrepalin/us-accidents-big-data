import time
from functools import partial
from typing import Any

from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.common.compat.module_loading import import_string
from airflow.providers.common.compat.sdk import AirflowException


class ConsumeFromTopicWithTimeoutOperator(ConsumeFromTopicOperator):
    """
    Kafka micro-batch operator.

    Завершает чтение при выполнении одного из условий:

    1. Достигнут max_messages.
    2. Истек max_wait_seconds.

    Все остальные параметры наследуются от
    ConsumeFromTopicOperator.
    """

    def __init__(
        self,
        *,
        max_wait_seconds: float = 10,
        **kwargs: Any,
    ) -> None:

        if max_wait_seconds <= 0:
            raise ValueError("max_wait_seconds must be greater than zero")

        self.max_wait_seconds = max_wait_seconds

        super().__init__(**kwargs)

    def execute(self, context):
        self._validate_commit_cadence_before_execute()

        consumer = self.hook.get_consumer()

        start_time = time.monotonic()
        deadline = start_time + self.max_wait_seconds

        messages_processed = 0
        apply_function_results = []

        try:
            # Испортируем callbacks
            if isinstance(self.apply_function, str):
                self.apply_function = import_string(self.apply_function)

            if isinstance(self.apply_function_batch, str):
                self.apply_function_batch = import_string(self.apply_function_batch)

            if self.apply_function is not None and not callable(self.apply_function):
                raise TypeError("apply_function must be callable")

            if self.apply_function_batch is not None and not callable(
                self.apply_function_batch
            ):
                raise TypeError("apply_function_batch must be callable")

            if (
                self.apply_function is not None
                and self.apply_function_batch is not None
            ):
                raise AirflowException(
                    "Use either apply_function or apply_function_batch, not both."
                )

            apply_callable = None

            if self.apply_function is not None:
                apply_callable = partial(
                    self.apply_function,
                    *self.apply_function_args,
                    **self.apply_function_kwargs,
                )
            elif self.apply_function_batch is not None:
                apply_callable = partial(
                    self.apply_function_batch,
                    *self.apply_function_args,
                    **self.apply_function_kwargs,
                )

            self.log.info(
                "Starting Kafka micro-batch: max_messages=%s, max_wait_seconds=%s",
                self.max_messages,
                self.max_wait_seconds,
            )

            while True:
                # Достигнут лимит сообщений
                if (
                    self.max_messages is not None
                    and messages_processed >= self.max_messages
                ):
                    self.log.info(
                        "Maximum message count reached: %s",
                        messages_processed,
                    )
                    break

                # Достигнут лимит по времени
                remaining_time = deadline - time.monotonic()

                if remaining_time <= 0:
                    self.log.info(
                        "Maximum waiting time reached: %s seconds",
                        self.max_wait_seconds,
                    )
                    break

                # Вычсиляем размер батча
                batch_size = self.max_batch_size

                if self.max_messages is not None:
                    batch_size = min(
                        batch_size,
                        self.max_messages - messages_processed,
                    )

                # Читаем сообщения
                messages = consumer.consume(
                    num_messages=batch_size,
                    timeout=min(
                        self.poll_timeout,
                        remaining_time,
                    ),
                )

                if not messages:
                    continue

                # Не коммитим сообщения с ошибками
                for message in messages:
                    if message.error():
                        raise AirflowException(
                            f"Kafka consumer error: {message.error()}"
                        )

                # Применяем callback к каждому сообщению
                if self.apply_function is not None:
                    for message in messages:
                        result = apply_callable(message)

                        if self.return_apply_function_results and result is not None:
                            apply_function_results.append(result)

                        messages_processed += 1
                # Применяем callback ко всему батчу
                elif self.apply_function_batch is not None:
                    apply_callable(messages)
                    messages_processed += len(messages)
                # Скипаем callback
                else:
                    messages_processed += len(messages)

                self.log.info(
                    "Processed %s messages in current task",
                    messages_processed,
                )

                # Коммитим после каждого батча
                if self.commit_cadence == "end_of_batch":
                    self.log.info("Committing Kafka offsets: end_of_batch")
                    consumer.commit()

            # Финальный коммит
            if self.commit_cadence == "end_of_operator":
                self.log.info("Committing Kafka offsets: end_of_operator")
                consumer.commit()

            self.log.info(
                "Kafka micro-batch completed. "
                "Messages processed: %s. Duration: %.2f seconds",
                messages_processed,
                time.monotonic() - start_time,
            )

        finally:
            try:
                consumer.close()
            except Exception:
                self.log.warning(
                    "Failed to close Kafka consumer",
                    exc_info=True,
                )

        if self.return_apply_function_results and self.apply_function is not None:
            return apply_function_results

        return None
