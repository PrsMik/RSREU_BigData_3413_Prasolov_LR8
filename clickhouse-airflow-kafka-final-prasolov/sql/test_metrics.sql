-- Сбор метрик из system.query_log (подставьте полученные query_id)
SYSTEM FLUSH LOGS;

SELECT
    query_id,
    query_duration_ms,
    read_rows,
    formatReadableSize (read_bytes) AS read_bytes,
    formatReadableSize (memory_usage) AS memory_usage
FROM
    system.query_log
WHERE
type = 'QueryFinish'
-- AND query_id IN ('<qid_A>', '<qid_B1>', '<qid_B2>', '<qid_C>')
AND query_id IN ('', '', '', '')
ORDER BY
    query_duration_ms DESC;