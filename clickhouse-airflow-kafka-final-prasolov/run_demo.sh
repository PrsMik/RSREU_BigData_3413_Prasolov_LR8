#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

LIMIT="${1:-120000}"
DELAY="${2:-0}"

CH_CONTAINER="$(docker ps --format '{{.Names}}\t{{.Image}}' | awk -F'\t' 'tolower($2) ~ /clickhouse/ && tolower($2) !~ /keeper/ && tolower($2) !~ /airflow/ {print $1; exit}')"
KAFKA_CONTAINER="$(docker ps --format '{{.Names}}\t{{.Image}}' | awk -F'\t' 'tolower($2) ~ /kafka/ && tolower($2) !~ /airflow/ && tolower($2) !~ /clickhouse/ {print $1; exit}')"

KAFKA_BIN_INFO="$(docker exec "$KAFKA_CONTAINER" sh -c '
  for d in /opt/kafka/bin /opt/bitnami/kafka/bin /usr/bin; do
    if [ -x "$d/kafka-consumer-groups.sh" ]; then echo "$d|.sh"; exit 0; fi
    if [ -x "$d/kafka-consumer-groups" ]; then echo "$d|"; exit 0; fi
  done
  exit 1
')"
KAFKA_DIR="${KAFKA_BIN_INFO%|*}"
KAFKA_EXT="${KAFKA_BIN_INFO#*|}"

echo "==> Контейнеры: ClickHouse=${CH_CONTAINER}, Kafka=${KAFKA_CONTAINER}"
echo "==> 1. Запуск stream_generator.py (limit=${LIMIT}, delay=${DELAY})..."
python3 "${PROJECT_DIR}/stream_generator.py" \
    --csv "${PROJECT_DIR}/data_jobs.csv" \
    --topic "data_jobs_stream" \
    --container "${KAFKA_CONTAINER}" \
    --limit "${LIMIT}" \
    --delay "${DELAY}"

echo "==> 2. Ожидание сброса батчей ClickHouse Kafka Engine (10 сек)..."
sleep 10

echo "==> 3. Состояние групп потребителей в Kafka (оффсеты и LAG):"
docker exec "$KAFKA_CONTAINER" "${KAFKA_DIR}/kafka-consumer-groups${KAFKA_EXT}" \
    --bootstrap-server kafka:9092 \
    --timeout 30000 \
    --all-groups \
    --describe || true

echo "--- Airflow Consumer Group ---"
docker exec "$KAFKA_CONTAINER" "${KAFKA_DIR}/kafka-consumer-groups${KAFKA_EXT}" \
    --bootstrap-server kafka:9092 \
    --describe \
    --group airflow_kafka_watcher_group || true

echo "==> 4. Распределение сообщений по партициям в staging.data_jobs_raw:"
docker exec -i "$CH_CONTAINER" clickhouse-client --user admin --password admin --format PrettyCompact <<'SQL'
SELECT
    _topic,
    _partition,
    count() AS messages_count,
    min(_offset) AS min_offset,
    max(_offset) AS max_offset,
    max(record_inserted_at) AS last_inserted_at
FROM staging.data_jobs_raw
GROUP BY _topic, _partition
ORDER BY _partition;
SQL

echo "==> 5. Сверка баланса по трем слоям:"
docker exec -i "$CH_CONTAINER" clickhouse-client --user admin --password admin --format PrettyCompact <<'SQL'
SELECT '1_staging_raw'    AS layer, count() AS rows_cnt FROM staging.data_jobs_raw
UNION ALL
SELECT '2_storage_clean'  AS layer, count() AS rows_cnt FROM storage.data_jobs_clean
UNION ALL
SELECT '3_staging_errors' AS layer, count() AS rows_cnt FROM staging.data_jobs_errors;
SQL

echo "==> 6. Причины отбраковки в staging.data_jobs_errors:"
docker exec -i "$CH_CONTAINER" clickhouse-client --user admin --password admin --format PrettyCompact <<'SQL'
SELECT
    error_reason,
    count() AS err_cnt
FROM staging.data_jobs_errors
GROUP BY error_reason
ORDER BY err_cnt DESC;
SQL