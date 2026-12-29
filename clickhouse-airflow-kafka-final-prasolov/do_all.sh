cd ~/clickhouse-airflow-kafka
chmod +x setup_lab8.sh run_demo.sh stream_generator.py

# Полная инициализация стенда, топика, ClickHouse и Airflow
./setup_lab8.sh

# Прогон 120 000 сообщений в поток и вывод отчета Kafka + ClickHouse
./run_demo.sh

# Вариант для живой демонстрации на защите (50 сообщений с паузой 0.1 сек)
./run_demo.sh 50 0.1