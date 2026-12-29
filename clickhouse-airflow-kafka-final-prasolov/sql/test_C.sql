-- Запрос C: По предрасчитанной витрине data_marts.data_jobs_mart_daily
SELECT
    queryID () AS qid,
    posted_date,
    job_country,
    job_title_short,
    countMerge (jobs_cnt) AS cnt,
    round(avgMerge (salary_avg), 2) AS avg_sal
FROM
    data_marts.data_jobs_mart_daily
WHERE
    job_country = 'United States'
    AND posted_date >= '2023-06-01'
    AND posted_date < '2023-09-01'
GROUP BY
    posted_date,
    job_country,
    job_title_short
ORDER BY
    posted_date,
    job_title_short SETTINGS use_query_cache = 0;