-- ============================================================================
-- Инициализация трехслойного DWH для датасета lukebarousse/data_jobs
-- Слои: staging -> storage -> data_marts
-- ============================================================================

CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS storage;
CREATE DATABASE IF NOT EXISTS data_marts;

-- ============================================================================
-- 1. СЛОЙ STAGING (Сырой слой, поток Kafka и карантин ошибок)
-- ============================================================================

DROP TABLE IF EXISTS staging.data_jobs_queue;
CREATE TABLE staging.data_jobs_queue
(
    job_title_short Nullable(String),
    job_title Nullable(String),
    job_location Nullable(String),
    job_via Nullable(String),
    job_schedule_type Nullable(String),
    job_work_from_home Nullable(String),
    search_location Nullable(String),
    job_posted_date Nullable(String),
    job_no_degree_mention Nullable(String),
    job_health_insurance Nullable(String),
    job_country Nullable(String),
    salary_rate Nullable(String),
    salary_year_avg Nullable(String),
    salary_hour_avg Nullable(String),
    company_name Nullable(String),
    job_skills Nullable(String),
    job_type_skills Nullable(String)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'data_jobs_stream',
    kafka_group_name = 'clickhouse_data_jobs_group',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_handle_error_mode = 'stream',
    kafka_flush_interval_ms = 5000,
    kafka_max_block_size = 10000;

DROP TABLE IF EXISTS staging.data_jobs_raw;
CREATE TABLE staging.data_jobs_raw
(
    job_title_short Nullable(String),
    job_title Nullable(String),
    job_location Nullable(String),
    job_via Nullable(String),
    job_schedule_type Nullable(String),
    job_work_from_home Nullable(String),
    search_location Nullable(String),
    job_posted_date Nullable(String),
    job_no_degree_mention Nullable(String),
    job_health_insurance Nullable(String),
    job_country Nullable(String),
    salary_rate Nullable(String),
    salary_year_avg Nullable(String),
    salary_hour_avg Nullable(String),
    company_name Nullable(String),
    job_skills Nullable(String),
    job_type_skills Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY (record_inserted_at, _partition, _offset)
TTL toDateTime(record_inserted_at) + INTERVAL 30 DAY DELETE;

DROP VIEW IF EXISTS staging.mv_data_jobs_kafka;
CREATE MATERIALIZED VIEW staging.mv_data_jobs_kafka TO staging.data_jobs_raw
(
    job_title_short Nullable(String),
    job_title Nullable(String),
    job_location Nullable(String),
    job_via Nullable(String),
    job_schedule_type Nullable(String),
    job_work_from_home Nullable(String),
    search_location Nullable(String),
    job_posted_date Nullable(String),
    job_no_degree_mention Nullable(String),
    job_health_insurance Nullable(String),
    job_country Nullable(String),
    salary_rate Nullable(String),
    salary_year_avg Nullable(String),
    salary_hour_avg Nullable(String),
    company_name Nullable(String),
    job_skills Nullable(String),
    job_type_skills Nullable(String),
    _message_timestamp Nullable(DateTime64(3, 'Europe/Moscow')),
    record_inserted_at DateTime64(3, 'Europe/Moscow'),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String)
)
AS
SELECT
    job_title_short,
    job_title,
    job_location,
    job_via,
    job_schedule_type,
    job_work_from_home,
    search_location,
    job_posted_date,
    job_no_degree_mention,
    job_health_insurance,
    job_country,
    salary_rate,
    salary_year_avg,
    salary_hour_avg,
    company_name,
    job_skills,
    job_type_skills,
    _timestamp_ms AS _message_timestamp,
    now64(3, 'Europe/Moscow') AS record_inserted_at,
    _topic,
    _partition,
    _offset,
    _error,
    _raw_message
FROM staging.data_jobs_queue;

DROP TABLE IF EXISTS staging.data_jobs_errors;
CREATE TABLE staging.data_jobs_errors
(
    job_title_short Nullable(String),
    job_title Nullable(String),
    job_location Nullable(String),
    job_via Nullable(String),
    job_schedule_type Nullable(String),
    job_work_from_home Nullable(String),
    search_location Nullable(String),
    job_posted_date Nullable(String),
    job_no_degree_mention Nullable(String),
    job_health_insurance Nullable(String),
    job_country Nullable(String),
    salary_rate Nullable(String),
    salary_year_avg Nullable(String),
    salary_hour_avg Nullable(String),
    company_name Nullable(String),
    job_skills Nullable(String),
    job_type_skills Nullable(String),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX raw_record_inserted_at_minmax raw_record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX idx_error_reason error_reason TYPE set(20) GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(record_inserted_at)
ORDER BY record_inserted_at;

DROP VIEW IF EXISTS staging.data_jobs_valid_view;
CREATE VIEW staging.data_jobs_valid_view
(
    job_title_short Enum8(
        'Business Analyst' = 1,
        'Cloud Engineer' = 2,
        'Data Analyst' = 3,
        'Data Engineer' = 4,
        'Data Scientist' = 5,
        'Machine Learning Engineer' = 6,
        'Senior Data Analyst' = 7,
        'Senior Data Engineer' = 8,
        'Senior Data Scientist' = 9,
        'Software Engineer' = 10
    ),
    job_title String,
    job_location Nullable(String),
    job_via LowCardinality(String),
    job_schedule_type LowCardinality(String),
    job_work_from_home Bool,
    search_location LowCardinality(String),
    job_posted_date DateTime('Europe/Moscow'),
    job_no_degree_mention Bool,
    job_health_insurance Bool,
    job_country LowCardinality(String),
    salary_rate LowCardinality(Nullable(String)),
    salary_year_avg Nullable(Decimal(18, 2)),
    salary_hour_avg Nullable(Decimal(18, 2)),
    company_name Nullable(String),
    job_skills Nullable(String),
    job_type_skills Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow')
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS (
        SELECT *
        FROM staging.data_jobs_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )
SELECT
    CAST(assumeNotNull(q0.job_title_short) AS Enum8(
        'Business Analyst' = 1,
        'Cloud Engineer' = 2,
        'Data Analyst' = 3,
        'Data Engineer' = 4,
        'Data Scientist' = 5,
        'Machine Learning Engineer' = 6,
        'Senior Data Analyst' = 7,
        'Senior Data Engineer' = 8,
        'Senior Data Scientist' = 9,
        'Software Engineer' = 10
    )) AS job_title_short,
    assumeNotNull(q0.job_title) AS job_title,
    nullIf(trim(coalesce(q0.job_location, '')), '') AS job_location,
    coalesce(nullIf(trim(coalesce(q0.job_via, '')), ''), 'Unknown') AS job_via,
    coalesce(nullIf(trim(coalesce(q0.job_schedule_type, '')), ''), 'Unknown') AS job_schedule_type,
    toBool(lower(coalesce(q0.job_work_from_home, '')) IN ('true', '1')) AS job_work_from_home,
    coalesce(nullIf(trim(coalesce(q0.search_location, '')), ''), 'Unknown') AS search_location,
    assumeNotNull(toDateTimeOrNull(q0.job_posted_date, 'Europe/Moscow')) AS job_posted_date,
    toBool(lower(coalesce(q0.job_no_degree_mention, '')) IN ('true', '1')) AS job_no_degree_mention,
    toBool(lower(coalesce(q0.job_health_insurance, '')) IN ('true', '1')) AS job_health_insurance,
    trim(assumeNotNull(q0.job_country)) AS job_country,
    nullIf(lower(trim(coalesce(q0.salary_rate, ''))), '') AS salary_rate,
    toDecimal64OrNull(nullIf(trim(coalesce(q0.salary_year_avg, '')), ''), 2) AS salary_year_avg,
    toDecimal64OrNull(nullIf(trim(coalesce(q0.salary_hour_avg, '')), ''), 2) AS salary_hour_avg,
    nullIf(trim(coalesce(q0.company_name, '')), '') AS company_name,
    nullIf(trim(coalesce(q0.job_skills, '')), '') AS job_skills,
    nullIf(trim(coalesce(q0.job_type_skills, '')), '') AS job_type_skills,
    q0.record_inserted_at AS raw_record_inserted_at
FROM q0
WHERE NOT (
    (isNotNull(q0._error) AND length(coalesce(q0._error, '')) > 0)
    OR isNull(toDateTimeOrNull(q0.job_posted_date, 'Europe/Moscow'))
    OR coalesce(toDateTimeOrNull(q0.job_posted_date, 'Europe/Moscow') < toDateTime('2020-01-01 00:00:00', 'Europe/Moscow'), 1)
    OR coalesce(toDateTimeOrNull(q0.job_posted_date, 'Europe/Moscow') > toDateTime('2030-01-01 00:00:00', 'Europe/Moscow'), 1)
    OR isNull(q0.job_title_short)
    OR coalesce(q0.job_title_short NOT IN (
        'Business Analyst', 'Cloud Engineer', 'Data Analyst', 'Data Engineer',
        'Data Scientist', 'Machine Learning Engineer', 'Senior Data Analyst',
        'Senior Data Engineer', 'Senior Data Scientist', 'Software Engineer'
    ), 1)
    OR isNull(q0.job_title) OR empty(trim(coalesce(q0.job_title, '')))
    OR isNull(q0.job_country) OR empty(trim(coalesce(q0.job_country, '')))
    OR lower(coalesce(q0.job_work_from_home, '')) NOT IN ('true', 'false', '1', '0')
    OR lower(coalesce(q0.job_no_degree_mention, '')) NOT IN ('true', 'false', '1', '0')
    OR lower(coalesce(q0.job_health_insurance, '')) NOT IN ('true', 'false', '1', '0')
    OR (
        notEmpty(trim(coalesce(q0.salary_year_avg, '')))
        AND (
            isNull(toDecimal64OrNull(q0.salary_year_avg, 2))
            OR coalesce(toDecimal64OrNull(q0.salary_year_avg, 2) <= 0, 1)
            OR coalesce(toDecimal64OrNull(q0.salary_year_avg, 2) > 2000000, 1)
        )
    )
    OR (
        notEmpty(trim(coalesce(q0.salary_hour_avg, '')))
        AND (
            isNull(toDecimal64OrNull(q0.salary_hour_avg, 2))
            OR coalesce(toDecimal64OrNull(q0.salary_hour_avg, 2) <= 0, 1)
            OR coalesce(toDecimal64OrNull(q0.salary_hour_avg, 2) > 1000, 1)
        )
    )
    OR (
        notEmpty(trim(coalesce(q0.salary_rate, '')))
        AND lower(coalesce(q0.salary_rate, '')) NOT IN ('year', 'hour', 'month', 'week', 'day')
    )
);

DROP VIEW IF EXISTS staging.data_jobs_errors_view;
CREATE VIEW staging.data_jobs_errors_view
(
    job_title_short Nullable(String),
    job_title Nullable(String),
    job_location Nullable(String),
    job_via Nullable(String),
    job_schedule_type Nullable(String),
    job_work_from_home Nullable(String),
    search_location Nullable(String),
    job_posted_date Nullable(String),
    job_no_degree_mention Nullable(String),
    job_health_insurance Nullable(String),
    job_country Nullable(String),
    salary_rate Nullable(String),
    salary_year_avg Nullable(String),
    salary_hour_avg Nullable(String),
    company_name Nullable(String),
    job_skills Nullable(String),
    job_type_skills Nullable(String),
    _topic LowCardinality(String),
    _partition UInt64,
    _offset UInt64,
    _error Nullable(String),
    _raw_message Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    error_reason LowCardinality(String)
)
AS
WITH
    {inserted_at_start:DateTime64(3, 'Europe/Moscow')} AS inserted_start,
    {inserted_at_end:DateTime64(3, 'Europe/Moscow')} AS inserted_end,
    q0 AS (
        SELECT *
        FROM staging.data_jobs_raw
        WHERE record_inserted_at > inserted_start
          AND record_inserted_at <= inserted_end
    )
SELECT
    q0.job_title_short,
    q0.job_title,
    q0.job_location,
    q0.job_via,
    q0.job_schedule_type,
    q0.job_work_from_home,
    q0.search_location,
    q0.job_posted_date,
    q0.job_no_degree_mention,
    q0.job_health_insurance,
    q0.job_country,
    q0.salary_rate,
    q0.salary_year_avg,
    q0.salary_hour_avg,
    q0.company_name,
    q0.job_skills,
    q0.job_type_skills,
    q0._topic,
    q0._partition,
    q0._offset,
    q0._error,
    q0._raw_message,
    q0.record_inserted_at AS raw_record_inserted_at,
    multiIf(
        isNotNull(q0._error) AND length(coalesce(q0._error, '')) > 0, 'kafka_json_parse_error',
        isNull(toDateTimeOrNull(q0.job_posted_date, 'Europe/Moscow')), 'bad_job_posted_date',
        coalesce(toDateTimeOrNull(q0.job_posted_date, 'Europe/Moscow') < toDateTime('2020-01-01 00:00:00', 'Europe/Moscow'), 1)
            OR coalesce(toDateTimeOrNull(q0.job_posted_date, 'Europe/Moscow') > toDateTime('2030-01-01 00:00:00', 'Europe/Moscow'), 1), 'out_of_range_posted_date',
        isNull(q0.job_title_short) OR coalesce(q0.job_title_short NOT IN (
            'Business Analyst', 'Cloud Engineer', 'Data Analyst', 'Data Engineer',
            'Data Scientist', 'Machine Learning Engineer', 'Senior Data Analyst',
            'Senior Data Engineer', 'Senior Data Scientist', 'Software Engineer'
        ), 1), 'bad_job_title_short',
        isNull(q0.job_title) OR empty(trim(coalesce(q0.job_title, ''))), 'empty_job_title',
        isNull(q0.job_country) OR empty(trim(coalesce(q0.job_country, ''))), 'empty_job_country',
        lower(coalesce(q0.job_work_from_home, '')) NOT IN ('true', 'false', '1', '0')
            OR lower(coalesce(q0.job_no_degree_mention, '')) NOT IN ('true', 'false', '1', '0')
            OR lower(coalesce(q0.job_health_insurance, '')) NOT IN ('true', 'false', '1', '0'), 'bad_boolean_flag',
        notEmpty(trim(coalesce(q0.salary_year_avg, '')))
            AND (
                isNull(toDecimal64OrNull(q0.salary_year_avg, 2))
                OR coalesce(toDecimal64OrNull(q0.salary_year_avg, 2) <= 0, 1)
                OR coalesce(toDecimal64OrNull(q0.salary_year_avg, 2) > 2000000, 1)
            ), 'bad_salary_year_avg',
        notEmpty(trim(coalesce(q0.salary_hour_avg, '')))
            AND (
                isNull(toDecimal64OrNull(q0.salary_hour_avg, 2))
                OR coalesce(toDecimal64OrNull(q0.salary_hour_avg, 2) <= 0, 1)
                OR coalesce(toDecimal64OrNull(q0.salary_hour_avg, 2) > 1000, 1)
            ), 'bad_salary_hour_avg',
        notEmpty(trim(coalesce(q0.salary_rate, '')))
            AND lower(coalesce(q0.salary_rate, '')) NOT IN ('year', 'hour', 'month', 'week', 'day'), 'bad_salary_rate',
        'unknown'
    ) AS error_reason
FROM q0
WHERE (
    (isNotNull(q0._error) AND length(coalesce(q0._error, '')) > 0)
    OR isNull(toDateTimeOrNull(q0.job_posted_date, 'Europe/Moscow'))
    OR coalesce(toDateTimeOrNull(q0.job_posted_date, 'Europe/Moscow') < toDateTime('2020-01-01 00:00:00', 'Europe/Moscow'), 1)
    OR coalesce(toDateTimeOrNull(q0.job_posted_date, 'Europe/Moscow') > toDateTime('2030-01-01 00:00:00', 'Europe/Moscow'), 1)
    OR isNull(q0.job_title_short)
    OR coalesce(q0.job_title_short NOT IN (
        'Business Analyst', 'Cloud Engineer', 'Data Analyst', 'Data Engineer',
        'Data Scientist', 'Machine Learning Engineer', 'Senior Data Analyst',
        'Senior Data Engineer', 'Senior Data Scientist', 'Software Engineer'
    ), 1)
    OR isNull(q0.job_title) OR empty(trim(coalesce(q0.job_title, '')))
    OR isNull(q0.job_country) OR empty(trim(coalesce(q0.job_country, '')))
    OR lower(coalesce(q0.job_work_from_home, '')) NOT IN ('true', 'false', '1', '0')
    OR lower(coalesce(q0.job_no_degree_mention, '')) NOT IN ('true', 'false', '1', '0')
    OR lower(coalesce(q0.job_health_insurance, '')) NOT IN ('true', 'false', '1', '0')
    OR (
        notEmpty(trim(coalesce(q0.salary_year_avg, '')))
        AND (
            isNull(toDecimal64OrNull(q0.salary_year_avg, 2))
            OR coalesce(toDecimal64OrNull(q0.salary_year_avg, 2) <= 0, 1)
            OR coalesce(toDecimal64OrNull(q0.salary_year_avg, 2) > 2000000, 1)
        )
    )
    OR (
        notEmpty(trim(coalesce(q0.salary_hour_avg, '')))
        AND (
            isNull(toDecimal64OrNull(q0.salary_hour_avg, 2))
            OR coalesce(toDecimal64OrNull(q0.salary_hour_avg, 2) <= 0, 1)
            OR coalesce(toDecimal64OrNull(q0.salary_hour_avg, 2) > 1000, 1)
        )
    )
    OR (
        notEmpty(trim(coalesce(q0.salary_rate, '')))
        AND lower(coalesce(q0.salary_rate, '')) NOT IN ('year', 'hour', 'month', 'week', 'day')
    )
);

-- ============================================================================
-- 2. СЛОЙ STORAGE (Очищенные и строго типизированные данные)
-- ============================================================================

DROP TABLE IF EXISTS storage.data_jobs_clean;
CREATE TABLE storage.data_jobs_clean
(
    job_title_short Enum8(
        'Business Analyst' = 1,
        'Cloud Engineer' = 2,
        'Data Analyst' = 3,
        'Data Engineer' = 4,
        'Data Scientist' = 5,
        'Machine Learning Engineer' = 6,
        'Senior Data Analyst' = 7,
        'Senior Data Engineer' = 8,
        'Senior Data Scientist' = 9,
        'Software Engineer' = 10
    ),
    job_title String,
    job_location Nullable(String),
    job_via LowCardinality(String),
    job_schedule_type LowCardinality(String),
    job_work_from_home Bool,
    search_location LowCardinality(String),
    job_posted_date DateTime('Europe/Moscow'),
    job_no_degree_mention Bool,
    job_health_insurance Bool,
    job_country LowCardinality(String),
    salary_rate LowCardinality(Nullable(String)),
    salary_year_avg Nullable(Decimal(18, 2)),
    salary_hour_avg Nullable(Decimal(18, 2)),
    company_name Nullable(String),
    job_skills Nullable(String),
    job_type_skills Nullable(String),
    raw_record_inserted_at DateTime64(3, 'Europe/Moscow'),
    record_inserted_at DateTime64(3, 'Europe/Moscow') DEFAULT now64(3, 'Europe/Moscow'),
    INDEX idx_raw_inserted_at raw_record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX idx_record_inserted_at record_inserted_at TYPE minmax GRANULARITY 1,
    INDEX idx_salary_year salary_year_avg TYPE minmax GRANULARITY 1,
    INDEX idx_job_via job_via TYPE set(50) GRANULARITY 1,
    INDEX idx_company_bloom company_name TYPE bloom_filter(0.01) GRANULARITY 1,
    PROJECTION p_country_role_daily (
        SELECT
            toDate(job_posted_date) AS posted_date,
            job_country,
            job_title_short,
            job_work_from_home,
            count() AS cnt,
            avg(toFloat64(salary_year_avg)) AS avg_salary
        GROUP BY posted_date, job_country, job_title_short, job_work_from_home
    )
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(job_posted_date)
ORDER BY (job_title_short, job_country, job_posted_date);

-- ============================================================================
-- 3. СЛОЙ DATA_MARTS (Аналитические витрины AggregatingMergeTree)
-- ============================================================================

DROP TABLE IF EXISTS data_marts.data_jobs_mart_daily;
CREATE TABLE data_marts.data_jobs_mart_daily
(
    posted_date Date,
    job_country LowCardinality(String),
    job_title_short Enum8(
        'Business Analyst' = 1,
        'Cloud Engineer' = 2,
        'Data Analyst' = 3,
        'Data Engineer' = 4,
        'Data Scientist' = 5,
        'Machine Learning Engineer' = 6,
        'Senior Data Analyst' = 7,
        'Senior Data Engineer' = 8,
        'Senior Data Scientist' = 9,
        'Software Engineer' = 10
    ),
    job_work_from_home Bool,
    jobs_cnt AggregateFunction(count),
    salary_disclosed_cnt AggregateFunction(countIf, UInt8),
    salary_sum AggregateFunction(sum, Nullable(Float64)),
    salary_avg AggregateFunction(avg, Nullable(Float64)),
    salary_min AggregateFunction(min, Nullable(Float64)),
    salary_max AggregateFunction(max, Nullable(Float64)),
    salary_p95 AggregateFunction(quantileTDigest(0.95), Nullable(Float64))
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(posted_date)
ORDER BY (job_country, job_title_short, job_work_from_home, posted_date);

DROP VIEW IF EXISTS data_marts.mv_data_jobs_mart_daily;
CREATE MATERIALIZED VIEW data_marts.mv_data_jobs_mart_daily
TO data_marts.data_jobs_mart_daily
AS
SELECT
    toDate(job_posted_date) AS posted_date,
    job_country,
    job_title_short,
    job_work_from_home,
    countState() AS jobs_cnt,
    countIfState(isNotNull(salary_year_avg)) AS salary_disclosed_cnt,
    sumState(toFloat64(salary_year_avg)) AS salary_sum,
    avgState(toFloat64(salary_year_avg)) AS salary_avg,
    minState(toFloat64(salary_year_avg)) AS salary_min,
    maxState(toFloat64(salary_year_avg)) AS salary_max,
    quantileTDigestState(0.95)(toFloat64(salary_year_avg)) AS salary_p95
FROM storage.data_jobs_clean
GROUP BY posted_date, job_country, job_title_short, job_work_from_home;

DROP VIEW IF EXISTS data_marts.v_data_jobs_mart_daily;
CREATE VIEW data_marts.v_data_jobs_mart_daily AS
SELECT
    posted_date,
    job_country,
    job_title_short,
    job_work_from_home,
    countMerge(jobs_cnt) AS total_jobs,
    countIfMerge(salary_disclosed_cnt) AS jobs_with_salary,
    round(sumMerge(salary_sum), 2) AS total_yearly_salary_fund,
    round(avgMerge(salary_avg), 2) AS avg_yearly_salary,
    round(minMerge(salary_min), 2) AS min_yearly_salary,
    round(maxMerge(salary_max), 2) AS max_yearly_salary,
    round(quantileTDigestMerge(0.95)(salary_p95), 2) AS p95_yearly_salary
FROM data_marts.data_jobs_mart_daily
GROUP BY posted_date, job_country, job_title_short, job_work_from_home;

DROP TABLE IF EXISTS data_marts.data_jobs_mart_hourly;
CREATE TABLE data_marts.data_jobs_mart_hourly
(
    posted_hour DateTime('Europe/Moscow'),
    job_title_short Enum8(
        'Business Analyst' = 1,
        'Cloud Engineer' = 2,
        'Data Analyst' = 3,
        'Data Engineer' = 4,
        'Data Scientist' = 5,
        'Machine Learning Engineer' = 6,
        'Senior Data Analyst' = 7,
        'Senior Data Engineer' = 8,
        'Senior Data Scientist' = 9,
        'Software Engineer' = 10
    ),
    job_via LowCardinality(String),
    job_schedule_type LowCardinality(String),
    jobs_cnt AggregateFunction(count),
    remote_cnt AggregateFunction(countIf, UInt8),
    hourly_rate_avg AggregateFunction(avg, Nullable(Float64)),
    hourly_rate_p95 AggregateFunction(quantileTDigest(0.95), Nullable(Float64))
)
ENGINE = AggregatingMergeTree
PARTITION BY toYYYYMM(posted_hour)
ORDER BY (job_title_short, job_via, job_schedule_type, posted_hour);

DROP VIEW IF EXISTS data_marts.mv_data_jobs_mart_hourly;
CREATE MATERIALIZED VIEW data_marts.mv_data_jobs_mart_hourly
TO data_marts.data_jobs_mart_hourly
AS
SELECT
    toStartOfHour(job_posted_date) AS posted_hour,
    job_title_short,
    job_via,
    job_schedule_type,
    countState() AS jobs_cnt,
    countIfState(job_work_from_home = true) AS remote_cnt,
    avgState(toFloat64(salary_hour_avg)) AS hourly_rate_avg,
    quantileTDigestState(0.95)(toFloat64(salary_hour_avg)) AS hourly_rate_p95
FROM storage.data_jobs_clean
GROUP BY posted_hour, job_title_short, job_via, job_schedule_type;

DROP VIEW IF EXISTS data_marts.v_data_jobs_mart_hourly;
CREATE VIEW data_marts.v_data_jobs_mart_hourly AS
SELECT
    posted_hour,
    job_title_short,
    job_via,
    job_schedule_type,
    countMerge(jobs_cnt) AS total_jobs,
    countIfMerge(remote_cnt) AS remote_jobs,
    round(avgMerge(hourly_rate_avg), 2) AS avg_hourly_rate,
    round(quantileTDigestMerge(0.95)(hourly_rate_p95), 2) AS p95_hourly_rate
FROM data_marts.data_jobs_mart_hourly
GROUP BY posted_hour, job_title_short, job_via, job_schedule_type;
