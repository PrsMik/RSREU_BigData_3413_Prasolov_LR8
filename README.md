# Data Jobs Streaming Pipeline

Проект демонстрирует сквозной событийно-управляемый конвейер данных (**Event-Driven End-to-End Data Pipeline**) о вакансиях в сфере Data Science и Data Engineering (`lukebarousse/data_jobs`) с использованием **Apache Kafka**, **ClickHouse** и **Apache Airflow**.

Данные из CSV-файла отправляются в Kafka (с намеренной инжекцией бизнес-ошибок и синтаксически битого JSON), автоматически вычитываются в ClickHouse через `Kafka Engine`, а Airflow отслеживает появление новых сообщений в асинхронном (`deferrable`) режиме и запускает инкрементальную ETL-обработку.

## Архитектура

- **Apache Kafka (KRaft)** — приём и хранение потока сообщений. Используется топик `data_jobs_stream` с тремя партициями (`replication-factor 1`). Чтение ведут две независимые consumer group: `clickhouse_data_jobs_group` и `airflow_kafka_watcher_group`.
- **ClickHouse** — трёхслойное хранилище и аналитическая обработка:
  - `staging` — таблица-очередь `data_jobs_queue` (`ENGINE = Kafka`, `kafka_handle_error_mode = 'stream'`), реактивная `mv_data_jobs_kafka`, буферная таблица сырых данных `data_jobs_raw` (`TTL 30 DAY`), карантин ошибок `data_jobs_errors` и параметризованные представления `data_jobs_valid_view` / `data_jobs_errors_view`;
  - `storage` — очищенная и строго типизированная таблица `data_jobs_clean` (`Enum8`, `LowCardinality`, `Decimal`, `Bool`, `DateTime`, skip-индексы и проекция `p_country_role_daily`);
  - `data_marts` — агрегированные витрины на `AggregatingMergeTree` (`data_jobs_mart_daily`, `data_jobs_mart_hourly`), обновляемые каскадно через `MATERIALIZED VIEW`, и представления чтения с `-Merge` (`v_data_jobs_mart_daily`, `v_data_jobs_mart_hourly`).
- **Apache Airflow** — событийно-управляемая оркестрация:
  - `data_jobs_kafka_watcher_dag` — управляющий DAG (`schedule="@continuous"`): асинхронно ждёт сообщение (`AwaitMessageSensor`), дренирует пачку (`ConsumeFromTopicOperator`, `commit_cadence="end_of_operator"`) и запускает ETL (`TriggerDagRunOperator`, `deferrable=True`);
  - `data_jobs_incremental_etl_dag` — рабочий идемпотентный ETL-DAG: ждёт сброса данных в ClickHouse (`SqlSensor`), загружает валидные и ошибочные строки по водяным знакам (`record_inserted_at`), передаёт счётчики через XCom и сверяет баланс слоёв.
- **Python generator (`stream_generator.py`)** — потоковое чтение `data_jobs.csv`, сериализация в JSON и отправка в топик Kafka (`RoundRobinPartitioner`).

## Структура ключевых файлов

```text
.
├── setup.sh                       # Автоматическое развёртывание и инициализация стенда
├── run_demo.sh                    # Запуск генератора потока и вывод контрольных метрик
├── watch_kafka.sh                 # Мониторинг оффсетов и LAG consumer groups в реальном времени
├── stream_generator.py            # Генератор JSON-потока с инжекцией аномалий и битого JSON
├── data_jobs.csv                  # Исходный датасет (скачивается автоматически через setup.sh)
├── sql/
│   ├── init_dwh.sql               # Полный DDL инициализации staging, storage и data_marts
│   ├── control.sql                # Сверка баланса, ошибок и витрин
│   ├── test_A.sql / B1 / B2 / C   # Запросы для сравнения производительности по слоям
│   ├── test_metrics.sql           # Сбор метрик из system.query_log
│   ├── test_projections.sql       # Проверка работы проекции через EXPLAIN
│   └── test_skips.sql             # Проверка работы skip-индекса через EXPLAIN
└── airflow/dags/
    ├── data_jobs_callbacks.py
    ├── data_jobs_kafka_watcher_dag.py
    └── data_jobs_incremental_etl_dag.py
```

## Установка и первый запуск

### 1. Подготовка проекта

Склонируйте репозиторий в рабочую директорию и перейдите в директорию `RSREU_BigData_3413_Prasolov_LR8/clickhouse-airflow-kafka-final-prasolov`.

Убедитесь, что:
- `sql/init_dwh.sql` находится в папке `./sql/`;
- файлы DAG-ов и `data_jobs_callbacks.py` размещены в `./airflow/dags/` (при этом в DAG-файлах используется импорт `from data_jobs_callbacks import on_failure_alert`).

### 2. Выдача прав на скрипты

Выполните из `RSREU_BigData_3413_Prasolov_LR8/clickhouse-airflow-kafka-final-prasolov`:

```bash
chmod +x setup.sh run_demo.sh watch_kafka.sh stream_generator.py
```

### 3. Развёртывание и инициализация стенда

Запустите скрипт подготовки:

```bash
sudo bash ./setup.sh ВСТАВИТЬ_IP_VM
```

Скрипт `setup.sh` автоматически:
- устанавливает IP_VM в `.env`;
- выставляет `AIRFLOW_UID` и права на `./airflow/dags`, `./airflow/logs` и `./fs/volumes`;
- поднимает контейнеры через `docker compose -f <compose-файл> up -d`;
- дожидается готовности ClickHouse, Kafka и Metadata DB Airflow и проверяет наличие провайдеров `clickhouse` и `kafka`;
- идемпотентно создаёт топик `data_jobs_stream` с 3 партициями (`--if-not-exists`) и выводит `--describe`;
- скачивает `data_jobs.csv` из Hugging Face (`lukebarousse/data_jobs`), если файл отсутствует;
- применяет `sql/init_dwh.sql` в ClickHouse;
- создаёт/обновляет подключения Airflow `click_test` и `kafka_default`;
- проверяет DAG-и на ошибки импорта и активирует (`unpause`) `data_jobs_incremental_etl_dag` и `data_jobs_kafka_watcher_dag`.

### 4. Проверка Airflow

Откройте веб-интерфейс Airflow по адресу `http://<IP_VM>:8080` (логин/пароль: `airflow` / `airflow`) и убедитесь, что:
- активны оба DAG: `data_jobs_kafka_watcher_dag` и `data_jobs_incremental_etl_dag`;
- настроены подключения `click_test` (ClickHouse, порт `8123`) и `kafka_default` (Apache Kafka, `kafka:9092`);
- при работе `data_jobs_kafka_watcher_dag` задачи `wait_for_signal` и `run_target_etl` переходят в фиолетовый статус `deferred`.

## Отправка данных и демонстрация

### 1. Запуск потока и контрольных проверок (`run_demo.sh`)

```bash
sudo bash ./run_demo.sh
```

Скрипт:
1. Запускает `stream_generator.py` и отправляет поток записей в `data_jobs_stream`.
2. Ждёт 10 секунд, пока ClickHouse сбросит батчи из `Kafka Engine` в `staging.data_jobs_raw`.
3. Выводит оффсеты и `LAG` для всех consumer groups (включая `clickhouse_data_jobs_group` и `airflow_kafka_watcher_group`).
4. Показывает распределение сообщений по трём партициям в `staging.data_jobs_raw`.
5. Выводит сверку баланса строк по слоям `staging.data_jobs_raw`, `storage.data_jobs_clean` и `staging.data_jobs_errors`.
6. Выводит разбивку отбракованных записей по `error_reason`.

Позиционные аргументы `run_demo.sh`:

| Позиция | Описание | По умолчанию |
|---|---|---|
| `$1` (`LIMIT`) | Количество строк CSV для отправки (`0` — весь файл) | `120000` |
| `$2` (`DELAY`) | Пауза между сообщениями в секундах | `0` |

Пример отправки 1 000 строк с паузой 0.05 сек:

```bash
./run_demo.sh 1000 0.05
```

### 2. Прямой запуск генератора (`stream_generator.py`)

Если нужно пропустить часть CSV (`--offset`) или переопределить топик/контейнер:

```bash
python3 stream_generator.py --limit 120000 --offset 0 --delay 0.0
```

| Аргумент | Описание | По умолчанию |
|---|---|---|
| `--csv` | Путь к CSV-файлу | `data_jobs.csv` |
| `--topic` | Имя топика Kafka | `data_jobs_stream` |
| `--container` | Имя контейнера Kafka (пусто — автоопределение) | `""` |
| `--limit` | Количество строк для отправки (`0` — весь файл) | `120000` |
| `--offset` | Количество строк CSV, пропускаемых в начале | `0` |
| `--delay` | Пауза между сообщениями в секундах | `0.0` |

Для проверки карантина ошибок генератор намеренно портит часть потока:
- каждое **25-е** сообщение — синтаксически битый JSON (перехватывается через `kafka_handle_error_mode = 'stream'` и получает `error_reason = 'kafka_json_parse_error'`);
- каждое **10-е** сообщение (кроме кратных 25) — бизнес-ошибка (некорректная дата, неизвестная роль, пустой заголовок, неверный булев флаг и др.).

### 3. Мониторинг consumer groups в реальном времени (`watch_kafka.sh`)

Откройте второй терминал и запустите:

```bash
sudo bash ./watch_kafka.sh
```

При необходимости можно передать адрес брокера аргументом (по умолчанию `kafka:9092`). Скрипт каждые 5 секунд обновляет вывод `kafka-consumer-groups --all-groups --describe`, позволяя наблюдать рост `LOG-END-OFFSET`, движение `CURRENT-OFFSET` и обнуление `LAG = 0` для обеих групп потребителей. Остановка — `Ctrl+C`.

### 4. Проверка оптимизации запросов в ClickHouse

Выполните SQL-скрипты из папки `sql/` (например, через DBeaver):
- `control.sql` — сверка баланса по трём слоям, причин брака в карантине и данных в витрине `data_marts.v_data_jobs_mart_daily`;
- `test_A.sql`, `test_B1.sql`, `test_B2.sql`, `test_C.sql` и `test_metrics.sql` — сравнение `query_duration_ms`, `read_rows` и `read_bytes` в `system.query_log` (с `SETTINGS use_query_cache = 0`);
- `test_projections.sql` и `test_skips.sql` — проверка выбора проекции `p_country_role_daily` и отсечения гранул skip-индексом `idx_salary_year` через `EXPLAIN indexes = 1`.

## Остановка и повторный запуск

Остановить контейнеры с сохранением накопленных данных:

```bash
docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml stop
```

Или остановить и удалить контейнеры без удаления томов (`volumes`):

```bash
docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml down
```

Повторный запуск стенда (после `stop`/`down` данные Kafka, ClickHouse и метаданные Airflow сохраняются):

```bash
docker compose -f docker-compose-clickhouse-airflow-kafka-final.yaml up -d
```

> **Примечание:** если ранее был выполнен `docker compose ... down -v` (удаление томов), для повторной инициализации топика, таблиц ClickHouse и подключений Airflow снова запустите `./setup.sh`.