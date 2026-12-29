import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor

from ЛР8.dag.data_jobs_callbacks import on_failure_alert

CLICKHOUSE_CONN_ID = "click_test"


def parse_ch_datetime(value) -> datetime | None:
    """Безопасно преобразует значение из XCom/ClickHouse в datetime."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=None)
    if isinstance(value, str):
        clean_val = value.strip().replace("T", " ").split("+")[0]
        for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
            try:
                return datetime.strptime(clean_val, fmt)
            except ValueError:
                continue
    raise ValueError(f"Не удалось распарсить дату ClickHouse: {value!r}")


def format_ch_dt(dt: datetime | None) -> str:
    """Форматирует datetime в строку DateTime64(3) для ClickHouse."""
    if dt is None:
        dt = datetime(1970, 1, 1, 0, 0, 0)
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 10, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure_alert,
    "sla": timedelta(minutes=15),
}

with DAG(
    dag_id="data_jobs_incremental_etl_dag",
    default_args=default_args,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["clickhouse", "etl", "data_jobs", "lab8"],
) as dag:

    # 1. Быстрый сенсор ожидания сброса (flush) батча из Kafka Engine в staging.data_jobs_raw
    wait_for_clickhouse_flush = SqlSensor(
        task_id="wait_for_clickhouse_flush",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            SELECT count()
            FROM staging.data_jobs_raw
            WHERE record_inserted_at > greatest(
                coalesce((SELECT maxOrNull(raw_record_inserted_at) FROM storage.data_jobs_clean), toDateTime64('1970-01-01 00:00:00.000', 3, 'Europe/Moscow')),
                coalesce((SELECT maxOrNull(raw_record_inserted_at) FROM staging.data_jobs_errors), toDateTime64('1970-01-01 00:00:00.000', 3, 'Europe/Moscow'))
            )
        """,
        mode="reschedule",
        poke_interval=5,
        timeout=90,
        soft_fail=True,
    )

    # 2. TaskGroup инкрементальной загрузки
    @task_group(group_id="load_group")
    def load_group():

        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql="SELECT maxOrNull(record_inserted_at) AS max_raw_inserted_at FROM staging.data_jobs_raw",
            do_xcom_push=True,
        )

        @task(task_id="load_valid_data")
        def load_valid_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            ti = kwargs["ti"]
            xcom_result = ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")

            if isinstance(xcom_result, list) and len(xcom_result) > 0:
                raw_val = xcom_result[0][0] if isinstance(xcom_result[0], (list, tuple)) else xcom_result[0]
            else:
                raw_val = xcom_result

            max_raw_time = parse_ch_datetime(raw_val)
            if max_raw_time is None:
                logging.info("Таблица staging.data_jobs_raw пуста. Вставлено: 0.")
                return 0

            res_target = hook.get_first("SELECT maxOrNull(raw_record_inserted_at) FROM storage.data_jobs_clean")
            max_target_time = parse_ch_datetime(res_target[0] if res_target else None)

            if max_target_time is not None and max_raw_time <= max_target_time:
                logging.info(f"Новых данных нет (max_raw={max_raw_time} <= max_target={max_target_time}). Вставлено: 0.")
                return 0

            rows_before = hook.get_first("SELECT count() FROM storage.data_jobs_clean")[0]

            param1 = format_ch_dt(max_target_time)
            param2 = format_ch_dt(max_raw_time)

            insert_sql = f"""
                INSERT INTO storage.data_jobs_clean
                (
                    job_title_short, job_title, job_location, job_via, job_schedule_type,
                    job_work_from_home, search_location, job_posted_date,
                    job_no_degree_mention, job_health_insurance, job_country,
                    salary_rate, salary_year_avg, salary_hour_avg,
                    company_name, job_skills, job_type_skills, raw_record_inserted_at
                )
                SELECT
                    job_title_short, job_title, job_location, job_via, job_schedule_type,
                    job_work_from_home, search_location, job_posted_date,
                    job_no_degree_mention, job_health_insurance, job_country,
                    salary_rate, salary_year_avg, salary_hour_avg,
                    company_name, job_skills, job_type_skills,
                    toDateTime64('{param2}', 3, 'Europe/Moscow') AS raw_record_inserted_at
                FROM staging.data_jobs_valid_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """
            hook.run(insert_sql)

            rows_after = hook.get_first("SELECT count() FROM storage.data_jobs_clean")[0]
            inserted_rows = rows_after - rows_before
            logging.info(f"Вставлено валидных записей в storage.data_jobs_clean: {inserted_rows}")
            return inserted_rows

        @task(task_id="load_error_data")
        def load_error_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            ti = kwargs["ti"]
            xcom_result = ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")

            if isinstance(xcom_result, list) and len(xcom_result) > 0:
                raw_val = xcom_result[0][0] if isinstance(xcom_result[0], (list, tuple)) else xcom_result[0]
            else:
                raw_val = xcom_result

            max_raw_time = parse_ch_datetime(raw_val)
            if max_raw_time is None:
                logging.info("Таблица staging.data_jobs_raw пуста. Ошибок вставлено: 0.")
                return 0

            res_target = hook.get_first("SELECT maxOrNull(raw_record_inserted_at) FROM staging.data_jobs_errors")
            max_target_time = parse_ch_datetime(res_target[0] if res_target else None)

            if max_target_time is not None and max_raw_time <= max_target_time:
                logging.info(f"Новых данных нет (max_raw={max_raw_time} <= max_err_target={max_target_time}). Ошибок: 0.")
                return 0

            rows_before = hook.get_first("SELECT count() FROM staging.data_jobs_errors")[0]

            param1 = format_ch_dt(max_target_time)
            param2 = format_ch_dt(max_raw_time)

            insert_sql = f"""
                INSERT INTO staging.data_jobs_errors
                (
                    job_title_short, job_title, job_location, job_via, job_schedule_type,
                    job_work_from_home, search_location, job_posted_date,
                    job_no_degree_mention, job_health_insurance, job_country,
                    salary_rate, salary_year_avg, salary_hour_avg,
                    company_name, job_skills, job_type_skills,
                    _topic, _partition, _offset, _error, _raw_message,
                    raw_record_inserted_at, error_reason
                )
                SELECT
                    job_title_short, job_title, job_location, job_via, job_schedule_type,
                    job_work_from_home, search_location, job_posted_date,
                    job_no_degree_mention, job_health_insurance, job_country,
                    salary_rate, salary_year_avg, salary_hour_avg,
                    company_name, job_skills, job_type_skills,
                    _topic, _partition, _offset, _error, _raw_message,
                    toDateTime64('{param2}', 3, 'Europe/Moscow') AS raw_record_inserted_at,
                    error_reason
                FROM staging.data_jobs_errors_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """
            hook.run(insert_sql)

            rows_after = hook.get_first("SELECT count() FROM staging.data_jobs_errors")[0]
            inserted_errors = rows_after - rows_before
            logging.info(f"Вставлено отбракованных записей в staging.data_jobs_errors: {inserted_errors}")
            return inserted_errors

        valid = load_valid_data()
        errors = load_error_data()
        get_max_raw_inserted_at >> [valid, errors]

        return {
            "valid": valid,
            "errors": errors,
            "max_raw_inserted_at": get_max_raw_inserted_at,
        }

    # 3. Сверка баланса строк и формирование сводки
    @task(task_id="check_results")
    def check_results(valid_rows: int, error_rows: int) -> dict:
        hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
        raw_cnt = hook.get_first("SELECT count() FROM staging.data_jobs_raw")[0]
        clean_cnt = hook.get_first("SELECT count() FROM storage.data_jobs_clean")[0]
        err_cnt = hook.get_first("SELECT count() FROM staging.data_jobs_errors")[0]

        summary = {
            "inserted_rows": valid_rows,
            "inserted_errors": error_rows,
            "batch_total": valid_rows + error_rows,
            "total_raw": raw_cnt,
            "total_clean": clean_cnt,
            "total_errors": err_cnt,
            "balance_diff": raw_cnt - (clean_cnt + err_cnt),
        }
        logging.info(f"Сводка XCom и проверка баланса: {summary}")
        if summary["balance_diff"] != 0:
            logging.warning(
                f"Внимание: разница между raw ({raw_cnt}) и clean+errors ({clean_cnt + err_cnt}) = {summary['balance_diff']}"
            )
        return summary

    # 4. Уведомление
    @task(task_id="notify")
    def notify(summary: dict) -> None:
        if summary["inserted_rows"] == 0 and summary["inserted_errors"] == 0:
            logging.warning("Новых строк в этом прогоне не было (идемпотентный запуск).")
        else:
            logging.info(
                f"ETL успешно завершен! Батч: valid={summary['inserted_rows']}, "
                f"errors={summary['inserted_errors']}. "
                f"Баланс по слоям (raw - (clean + errors)) = {summary['balance_diff']}"
            )

    load_res = load_group()
    check_task = check_results(load_res["valid"], load_res["errors"])
    notify_task = notify(check_task)

    wait_for_clickhouse_flush >> load_res["max_raw_inserted_at"]
    [load_res["valid"], load_res["errors"]] >> check_task >> notify_task
