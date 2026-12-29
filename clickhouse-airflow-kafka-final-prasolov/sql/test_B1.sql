-- Запрос B1: По storage.data_jobs_clean БЕЗ проекции (принудительно отключена)
SELECT
    queryID () AS qid,
    toDate (job_posted_date) AS posted_date,
    job_country,
    job_title_short,
    count() AS cnt,
    round(avg(toFloat64 (salary_year_avg)), 2) AS avg_sal
FROM
    storage.data_jobs_clean
WHERE
    job_country = 'United States'
    AND toDate (job_posted_date) >= '2023-06-01'
    AND toDate (job_posted_date) < '2023-09-01'
GROUP BY
    posted_date,
    job_country,
    job_title_short
ORDER BY
    posted_date,
    job_title_short SETTINGS use_query_cache = 0,
    optimize_use_projections = 0;