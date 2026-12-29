from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor

from ЛР8.dag.data_jobs_callbacks import on_failure_alert

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": on_failure_alert,
}

with DAG(
    dag_id="data_jobs_kafka_watcher_dag",
    default_args=default_args,
    start_date=datetime(2026, 10, 1),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["kafka", "watcher", "deferrable", "lab8"],
) as dag:

    # 1. Асинхронно слушаем топик (не занимаем слот воркера, пока поток остановлен)
    wait_for_signal = AwaitMessageSensor(
        task_id="wait_for_signal",
        kafka_config_id="kafka_default",
        topics=["data_jobs_stream"],
        apply_function="data_jobs_callbacks.any_message_exists",
        commit_cadence="end_of_operator",
        deferrable=True,
    )

    # 2. Вычитываем и коммитим весь накопленный батч до конца топика,
    #    чтобы не запускать ETL-DAG по разу на каждое отдельное сообщение
    drain_message_batch = ConsumeFromTopicOperator(
        task_id="drain_message_batch",
        kafka_config_id="kafka_default",
        topics=["data_jobs_stream"],
        apply_function="data_jobs_callbacks.log_and_drain_message",
        commit_cadence="end_of_operator",
        max_messages=200000,   # Хватит на дренирование крупной пачки >100K за один цикл
        poll_timeout=10.0,     # Ждем до 10 сек пустого ответа перед завершением
    )

    # 3. Запускаем основной ETL-DAG и асинхронно ожидаем его завершения через Triggerer
    run_target_etl = TriggerDagRunOperator(
        task_id="run_target_etl",
        trigger_dag_id="data_jobs_incremental_etl_dag",
        wait_for_completion=True,
        deferrable=True,
        poke_interval=10,
    )

    wait_for_signal >> drain_message_batch >> run_target_etl
