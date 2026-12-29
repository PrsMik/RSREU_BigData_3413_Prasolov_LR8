-- 1. Сверка баланса по трем слоям: N_raw = N_valid + N_errors
SELECT
    '1_staging_raw' AS layer,
    count() AS rows_cnt
FROM
    staging.data_jobs_raw
UNION ALL
SELECT
    '2_storage_clean' AS layer,
    count() AS rows_cnt
FROM
    storage.data_jobs_clean
UNION ALL
SELECT
    '3_staging_errors' AS layer,
    count() AS rows_cnt
FROM
    staging.data_jobs_errors;

-- 2. Разбивка ошибок в карантине по error_reason (включая kafka_json_parse_error)
SELECT
    error_reason,
    count() AS err_cnt,
    any (_error) AS sample_kafka_error,
    any (_raw_message) AS sample_raw_msg
FROM
    staging.data_jobs_errors
GROUP BY
    error_reason
ORDER BY
    err_cnt DESC;

-- 3. Проверка автоматической витрины data_marts (через -Merge VIEW)
SELECT
    *
FROM
    data_marts.v_data_jobs_mart_daily
WHERE
    total_jobs > 0
ORDER BY
    posted_date DESC,
    total_jobs DESC
LIMIT
    20;