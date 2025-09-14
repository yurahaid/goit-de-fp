# Завдання 1. Building an End-to-End Streaming Pipeline
### athlete_event_results - перенесені з таблиці в kafka topic
![task_1_athlete_events_in_kafka](task_1_athlete_events_in_kafka.png)
### Результат фінальної агрегації в kafka topic
![task_1_athlete_events_in_kafka](task_1_aggregation_in_kafka.png)
### Результат фінальної агрегації в mysql таблиці
![task_1_athlete_events_in_kafka](task_1_aggregation_in_mysql.png)


# Завдання 2. Building an End-to-End Batch Data Lake
### Демонстрація успішного відпрацювання dag в Airflow
![task_2_success_dag](task_2_success_dag.png)

### landing_to_bronze 
#### Перенесені athlete_bio в parquet таблицю
![task_2_landing_to_bronze_bio](task_2_landing_to_bronze_bio.png)
#### Перенесені athlete_event_results в parquet таблицю
![task_2_landing_to_bronze_results](task_2_landing_to_bronze_results.png)


### bronze_to_silver 
#### Оброблені athlete_bio
![task_2_bronze_to_silver_bio](task_2_bronze_to_silver_bio.png)
#### Оброблені athlete_event_results
![task_2_bronze_to_silver_results](task_2_bronze_to_silver_results.png)

### silver_to_gold 
#### Агрегований результат
![task_2_silver_to_gold_result](task_2_silver_to_gold_result.png)