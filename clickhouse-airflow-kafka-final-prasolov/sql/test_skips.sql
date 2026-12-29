EXPLAIN indexes = 1
SELECT
    count()
FROM
    storage.data_jobs_clean
WHERE
    salary_year_avg > 350000 SETTINGS use_query_cache = 0,
    optimize_use_projections = 0,
    use_skip_indexes = 1,
    force_data_skipping_indices = 'idx_salary_year';