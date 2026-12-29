#!/usr/bin/env bash
set -euo pipefail

KAFKA_CONTAINER="$(docker ps --format '{{.Names}}\t{{.Image}}' | awk -F'\t' 'tolower($2) ~ /kafka/ && tolower($2) !~ /airflow/ && tolower($2) !~ /clickhouse/ {print $1; exit}')"
if [[ -z "$KAFKA_CONTAINER" ]]; then
    echo "ОШИБКА: контейнер Kafka не найден" >&2
    exit 1
fi

KAFKA_BIN_INFO="$(docker exec "$KAFKA_CONTAINER" sh -c '
  for d in /opt/kafka/bin /opt/bitnami/kafka/bin /usr/bin; do
    if [ -x "$d/kafka-consumer-groups.sh" ]; then echo "$d|.sh"; exit 0; fi
    if [ -x "$d/kafka-consumer-groups" ]; then echo "$d|"; exit 0; fi
  done
  exit 1
')"
KAFKA_DIR="${KAFKA_BIN_INFO%|*}"
KAFKA_EXT="${KAFKA_BIN_INFO#*|}"

# Можно передать bootstrap-server аргументом, по умолчанию kafka:9092
BOOTSTRAP="${1:-kafka:9092}"

echo "Мониторинг ${KAFKA_CONTAINER} (${BOOTSTRAP}, Ctrl+C для выхода)..."
while true; do
    OUTPUT="$(
        echo "Время: $(date '+%Y-%m-%d %H:%M:%S')"
        docker exec "$KAFKA_CONTAINER" "${KAFKA_DIR}/kafka-consumer-groups${KAFKA_EXT}" \
            --bootstrap-server "${BOOTSTRAP}" \
            --timeout 30000 \
            --all-groups \
            --describe 2>&1 || true
    )"
    clear
    printf "%s\n" "$OUTPUT"
    sleep 5
done