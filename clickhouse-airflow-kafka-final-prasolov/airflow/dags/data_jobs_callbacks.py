import logging


def any_message_exists(message) -> bool:
    """
    Коллбэк для AwaitMessageSensor (deferrable=True).
    Срабатывает на первое же непрочитанное сообщение в топике data_jobs_stream.
    """
    if message is not None:
        logging.info(
            f"[WATCHER] Обнаружено новое сообщение в Kafka: "
            f"topic={message.topic()}, partition={message.partition()}, offset={message.offset()}"
        )
        return True
    return False


def log_and_drain_message(message) -> None:
    """
    Коллбэк для ConsumeFromTopicOperator.
    Вычитывает пачку сообщений, логирует метаданные и смещает offset группы Airflow.
    """
    if message is not None:
        # Логируем метаданные без перегрузки логов телом каждого из тысяч сообщений
        if message.offset() % 1000 == 0:
            logging.info(
                f"[DRAIN] Прочитано сообщение: partition={message.partition()}, "
                f"offset={message.offset()}, key={message.key()}"
            )


def on_failure_alert(context) -> None:
    """Вызывается один раз после исчерпания всех retries у таска."""
    ti = context["task_instance"]
    exception = context.get("exception")
    logging.error(
        f"[ALERT] Task '{ti.task_id}' в DAG '{ti.dag_id}' окончательно упал! "
        f"run_id={context.get('run_id')}, try_number={ti.try_number}, error={exception}"
    )