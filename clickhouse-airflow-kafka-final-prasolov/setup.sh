#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

# 1. Определение IP-адреса VM (можно передать первым аргументом: ./setup_lab8.sh 192.168.56.102)
VM_IP="${1:-$(ip -4 route get 1.1.1.1 2>/dev/null | awk '{for(i=1;i<=NF;i++) if($i=="src") print $(i+1)}' | head -n1)}"
if [[ -z "${VM_IP}" ]]; then
    VM_IP="$(hostname -I | awk '{print $1}')"
fi
echo "==> Используемый IP VM: ${VM_IP}"

# 2. Автопоиск docker-compose файла
COMPOSE_FILE="$(ls docker-compose*.y*ml 2>/dev/null | head -n1 || true)"
if [[ -z "${COMPOSE_FILE}" ]]; then
    echo "ОШИБКА: не найден docker-compose*.yaml в ${PROJECT_DIR}" >&2
    exit 1
fi
echo "==> Найден compose-файл: ${COMPOSE_FILE}"

ENV_FILE="${PROJECT_DIR}/.env"
touch "$ENV_FILE"

set_env_var() {
    local key="$1"
    local val="$2"
    if grep -qE "^${key}=" "$ENV_FILE"; then
        sed -i -E "s|^${key}=.*|${key}=${val}|" "$ENV_FILE"
    else
        if [[ -s "$ENV_FILE" && -n "$(tail -c1 "$ENV_FILE")" ]]; then
            echo "" >> "$ENV_FILE"
        fi
        echo "${key}=${val}" >> "$ENV_FILE"
    fi
}

AIRFLOW_UID="$(id -u)"
set_env_var "VM_IP" "$VM_IP"
set_env_var "AIRFLOW_UID" "$AIRFLOW_UID"
export VM_IP AIRFLOW_UID

# 3. Выдача прав на тома и папки Airflow
echo "==> Настройка прав доступа..."
mkdir -p ./airflow/dags ./airflow/logs ./sql
chmod -R 775 ./airflow/dags ./airflow/logs
if [[ -d ./fs/volumes ]]; then
    chmod -R 775 ./fs/volumes
fi

# 4. Запуск стенда
echo "==> Запуск Docker Compose..."
docker compose --env-file "${ENV_FILE}" -f "${COMPOSE_FILE}" up -d

# Поиск имён контейнеров по образу ({{.Image}}), чтобы не путать из-за имени папки проекта
sleep 3
CH_CONTAINER="$(docker ps --format '{{.Names}}\t{{.Image}}' | awk -F'\t' 'tolower($2) ~ /clickhouse/ && tolower($2) !~ /keeper/ && tolower($2) !~ /airflow/ {print $1; exit}')"
KAFKA_CONTAINER="$(docker ps --format '{{.Names}}\t{{.Image}}' | awk -F'\t' 'tolower($2) ~ /kafka/ && tolower($2) !~ /airflow/ && tolower($2) !~ /clickhouse/ {print $1; exit}')"
AIRFLOW_CONTAINER="$(docker ps --format '{{.Names}}\t{{.Label "com.docker.compose.service"}}' | awk -F'\t' 'tolower($2) ~ /scheduler/ || tolower($1) ~ /scheduler/ {print $1; exit}')"

if [[ -z "$CH_CONTAINER" || -z "$KAFKA_CONTAINER" || -z "$AIRFLOW_CONTAINER" ]]; then
    echo "ОШИБКА: не удалось найти все контейнеры (CH='$CH_CONTAINER', KAFKA='$KAFKA_CONTAINER', AIRFLOW='$AIRFLOW_CONTAINER')" >&2
    docker compose -f "${COMPOSE_FILE}" ps
    exit 1
fi

echo "==> Контейнеры: ClickHouse=${CH_CONTAINER}, Kafka=${KAFKA_CONTAINER}, Airflow=${AIRFLOW_CONTAINER}"

# Определение пути к утилитам Kafka
KAFKA_BIN_INFO="$(docker exec "$KAFKA_CONTAINER" sh -c '
  for d in /opt/kafka/bin /opt/bitnami/kafka/bin /usr/bin; do
    if [ -x "$d/kafka-topics.sh" ]; then echo "$d|.sh"; exit 0; fi
    if [ -x "$d/kafka-topics" ]; then echo "$d|"; exit 0; fi
  done
  exit 1
')"
KAFKA_DIR="${KAFKA_BIN_INFO%|*}"
KAFKA_EXT="${KAFKA_BIN_INFO#*|}"

# 5. Ожидание готовности сервисов
echo "==> Ожидание готовности ClickHouse..."
until docker exec "$CH_CONTAINER" clickhouse-client --user admin --password admin --query "SELECT 1" >/dev/null 2>&1; do
    sleep 2
done

echo "==> Ожидание готовности Kafka..."
until docker exec "$KAFKA_CONTAINER" "${KAFKA_DIR}/kafka-topics${KAFKA_EXT}" --bootstrap-server kafka:9092 --list >/dev/null 2>&1; do
    sleep 2
done

echo "==> Ожидание готовности Airflow Metadata DB..."
until docker exec "$AIRFLOW_CONTAINER" airflow db check >/dev/null 2>&1; do
    sleep 3
done

echo "==> Проверка провайдеров Airflow:"
docker exec "$AIRFLOW_CONTAINER" pip list | grep -iE "clickhouse|kafka" || true

# 6. Создание топика Kafka (идемпотентно)
echo "==> Создание топика data_jobs_stream (3 партиции)..."
docker exec "$KAFKA_CONTAINER" "${KAFKA_DIR}/kafka-topics${KAFKA_EXT}" \
    --bootstrap-server kafka:9092 \
    --create \
    --if-not-exists \
    --topic data_jobs_stream \
    --partitions 3 \
    --replication-factor 1

docker exec "$KAFKA_CONTAINER" "${KAFKA_DIR}/kafka-topics${KAFKA_EXT}" \
    --bootstrap-server kafka:9092 \
    --describe \
    --topic data_jobs_stream

# 7. Скачивание датасета lukebarousse/data_jobs
if [[ ! -f "${PROJECT_DIR}/data_jobs.csv" ]]; then
    echo "==> Скачивание data_jobs.csv с HuggingFace..."
    curl -fL -o "${PROJECT_DIR}/data_jobs.csv" \
        "https://huggingface.co/datasets/lukebarousse/data_jobs/resolve/main/data_jobs.csv"
else
    echo "==> Файл data_jobs.csv уже существует, пропускаем скачивание."
fi
echo "==> Количество строк в CSV: $(wc -l < "${PROJECT_DIR}/data_jobs.csv")"

# 8. Инициализация 3-слойного DWH в ClickHouse
if [[ -f "${PROJECT_DIR}/sql/init_dwh.sql" ]]; then
    echo "==> Применение sql/init_dwh.sql в ClickHouse..."
    docker exec -i "$CH_CONTAINER" clickhouse-client \
        --user admin --password admin \
        --multiquery < "${PROJECT_DIR}/sql/init_dwh.sql"
    echo "==> Таблицы в ClickHouse успешно созданы."
else
    echo "ВНИМАНИЕ: файл sql/init_dwh.sql не найден, шаг пропущен."
fi

# 9. Автоматическая настройка подключений в Airflow
echo "==> Настройка подключений Airflow (click_test и kafka_default)..."
CH_CONN_TYPE="$(docker exec "$AIRFLOW_CONTAINER" python3 -c "from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook; print(ClickHouseHook.conn_type)")"
CH_HOST_IN_DOCKER="${VM_IP}"
for h in clickhouse clickhouse-single-node; do
    if docker exec "$AIRFLOW_CONTAINER" getent hosts "$h" >/dev/null 2>&1; then
        CH_HOST_IN_DOCKER="$h"
        break
    fi
done

docker exec "$AIRFLOW_CONTAINER" airflow connections delete click_test >/dev/null 2>&1 || true
docker exec "$AIRFLOW_CONTAINER" airflow connections add click_test \
    --conn-type "${CH_CONN_TYPE}" \
    --conn-host "${CH_HOST_IN_DOCKER}" \
    --conn-port 8123 \
    --conn-login admin \
    --conn-password admin

docker exec "$AIRFLOW_CONTAINER" airflow connections delete kafka_default >/dev/null 2>&1 || true
docker exec "$AIRFLOW_CONTAINER" airflow connections add kafka_default \
    --conn-type kafka \
    --conn-extra '{"bootstrap.servers": "kafka:9092", "group.id": "airflow_kafka_watcher_group", "security.protocol": "PLAINTEXT", "auto.offset.reset": "earliest"}'

# 10. Проверка ошибок импорта DAG и включение DAG-ов
echo "==> Ожидание парсинга DAG-ов Airflow (15 сек)..."
sleep 15
docker exec "$AIRFLOW_CONTAINER" airflow dags reserialize
docker exec "$AIRFLOW_CONTAINER" airflow dags list-import-errors || true

echo "==> Активация DAG-ов (unpause)..."
docker exec "$AIRFLOW_CONTAINER" airflow dags unpause data_jobs_incremental_etl_dag || true
docker exec "$AIRFLOW_CONTAINER" airflow dags unpause data_jobs_kafka_watcher_dag || true

echo "===================================================================="
echo "Стенд готов! Airflow UI: http://${VM_IP}:8080 (airflow / airflow)"
echo "Для запуска потока и снятия метрик выполните: ./run_demo.sh"
echo "===================================================================="