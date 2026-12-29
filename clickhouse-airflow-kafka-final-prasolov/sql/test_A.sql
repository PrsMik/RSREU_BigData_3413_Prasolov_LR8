-- Запрос A: По сырой таблице staging.data_jobs_raw (без типизации, индекса и проекции)
SELECT
    queryID () AS qid,
    toDate (toDateTimeOrNull (job_posted_date, 'Europe/Moscow')) AS posted_date,
    job_country,
    job_title_short,
    count() AS cnt,
    round(avg(toFloat64OrNull (salary_year_avg)), 2) AS avg_sal
FROM
    staging.data_jobs_raw
WHERE
    job_country = 'United States'
    AND toDateTimeOrNull (job_posted_date, 'Europe/Moscow') >= '2023-06-01 00:00:00'
    AND toDateTimeOrNull (job_posted_date, 'Europe/Moscow') < '2023-09-01 00:00:00'
GROUP BY
    posted_date,
    job_country,
    job_title_short
ORDER BY
    posted_date,
    job_title_short SETTINGS use_query_cache = 0;