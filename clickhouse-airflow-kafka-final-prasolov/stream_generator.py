#!/usr/bin/env python3
import argparse
import csv
import json
import subprocess
import sys
import time


def detect_kafka_container() -> str:
    out = subprocess.check_output(
        ["docker", "ps", "--format", "{{.Names}}\t{{.Image}}"], text=True
    )
    for line in out.splitlines():
        name, _, image = line.partition("\t")
        img = image.lower()
        if "kafka" in img and "airflow" not in img and "clickhouse" not in img:
            return name
    raise RuntimeError("Не найден запущенный контейнер Kafka (проверьте docker ps).")


def detect_producer_bin(container: str) -> str:
    candidates = [
        "/opt/kafka/bin/kafka-console-producer.sh",
        "/opt/bitnami/kafka/bin/kafka-console-producer.sh",
        "/usr/bin/kafka-console-producer",
    ]
    for path in candidates:
        res = subprocess.run(
            ["docker", "exec", container, "test", "-x", path],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        if res.returncode == 0:
            return path
    raise RuntimeError(f"В контейнере {container} не найден kafka-console-producer.")


def inject_business_error(row: dict, idx: int) -> tuple[dict, str]:
    corrupted = dict(row)
    variant = (idx // 10) % 5
    if variant == 0:
        corrupted["salary_year_avg"] = "-75000.00"
        return corrupted, "negative_salary_year"
    elif variant == 1:
        corrupted["job_posted_date"] = "not_a_valid_date"
        return corrupted, "bad_posted_date"
    elif variant == 2:
        corrupted["job_title_short"] = "AI Space Wizard"
        return corrupted, "unknown_job_title_short"
    elif variant == 3:
        corrupted["job_title"] = ""
        return corrupted, "empty_job_title"
    else:
        corrupted["job_work_from_home"] = "maybe_remote"
        return corrupted, "bad_boolean_flag"


def main():
    parser = argparse.ArgumentParser(description="Kafka Stream Generator for lukebarousse/data_jobs")
    parser.add_argument("--csv", default="data_jobs.csv", help="Путь к CSV файлу")
    parser.add_argument("--topic", default="data_jobs_stream", help="Топик Kafka")
    parser.add_argument("--container", default="", help="Имя контейнера Kafka (автоопределение, если пусто)")
    parser.add_argument("--limit", type=int, default=120000, help="Сколько строк отправить (0 = весь файл)")
    parser.add_argument("--offset", type=int, default=0, help="Сколько строк CSV пропустить в начале")
    parser.add_argument("--delay", type=float, default=0.0, help="Пауза между сообщениями в секундах")
    args = parser.parse_args()

    container = args.container or detect_kafka_container()
    producer_bin = detect_producer_bin(container)
    print(f"==> Kafka container: {container}, producer: {producer_bin}")

    cmd = [
        "docker", "exec", "-i", container,
        producer_bin,
        "--bootstrap-server", "kafka:9092",
        "--topic", args.topic,
        "--producer-property", "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
    ]

    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, text=True, bufsize=1)
    sent = valid_cnt = biz_err_cnt = broken_json_cnt = 0

    try:
        with open(args.csv, mode="r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for row_num, raw_row in enumerate(reader, start=1):
                if row_num <= args.offset:
                    continue
                if args.limit > 0 and sent >= args.limit:
                    break

                idx = sent + 1
                clean_row = {k: (v if v != "" else None) for k, v in raw_row.items()}

                if idx % 25 == 0:
                    payload = f'{{"broken_json_payload": {idx}, "job_title_short": "Data Engineer"'
                    broken_json_cnt += 1
                    tag = "BROKEN_JSON"
                elif idx % 10 == 0:
                    err_row, err_tag = inject_business_error(clean_row, idx)
                    payload = json.dumps(err_row, ensure_ascii=False)
                    biz_err_cnt += 1
                    tag = f"BIZ_ERR({err_tag})"
                else:
                    payload = json.dumps(clean_row, ensure_ascii=False)
                    valid_cnt += 1
                    tag = "VALID"

                proc.stdin.write(payload + "\n")
                sent += 1

                if sent % 5000 == 0 or args.delay > 0:
                    proc.stdin.flush()
                    print(f"[#{sent}] [{tag}] valid={valid_cnt}, biz_err={biz_err_cnt}, broken_json={broken_json_cnt}")

                if args.delay > 0:
                    time.sleep(args.delay)

        proc.stdin.flush()
    except KeyboardInterrupt:
        print("\nОстановка генератора по Ctrl+C...", file=sys.stderr)
    except BrokenPipeError:
        print("\nОШИБКА: kafka-console-producer завершился досрочно.", file=sys.stderr)
    finally:
        if proc.stdin:
            try:
                proc.stdin.close()
            except BrokenPipeError:
                pass
        proc.wait()

    print(
        f"Готово! Отправлено всего: {sent} | Валидных: {valid_cnt} | "
        f"Бизнес-ошибок: {biz_err_cnt} | Битых JSON: {broken_json_cnt}"
    )


if __name__ == "__main__":
    main()