from airflow import DAG
from datetime import datetime
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# Аргументи за замовчуванням для DAG
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 8, 4, 0, 0),
}

# Визначення DAG
with DAG(
        'yurii_haid_final_project',
        default_args=default_args,
        catchup=False,
        schedule_interval=None,
        tags=["yurii_haid"]
) as dag:
    landing_to_bronze = SparkSubmitOperator(
        application='dags/yurill_haid_final_project/landing_to_bronze.py',
        task_id='landing_to_bronze',
        conn_id='spark-default',
        verbose=1,
        dag=dag,
    )

    bronze_to_silver = SparkSubmitOperator(
        application='dags/yurill_haid_final_project/bronze_to_silver.py',
        task_id='bronze_to_silver',
        conn_id='spark-default',
        verbose=1,
        dag=dag,
    )

    silver_to_gold = SparkSubmitOperator(
        application='dags/yurill_haid_final_project/silver_to_gold.py',
        task_id='silver_to_gold',
        conn_id='spark-default',
        verbose=1,
        dag=dag,
    )

    landing_to_bronze >> bronze_to_silver >> silver_to_gold