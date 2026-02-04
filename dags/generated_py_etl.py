from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime


def extract():
    print('extract')

def transform():
    print('transform')

def load():
    print('load')


with DAG(
    dag_id="generated_py_etl",
    start_date=datetime(2026, 1, 31),
    schedule_interval="@daily",
    catchup=False,
    tags=["py-auto"]
) as dag:

    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load
    )




    extract_task >> transform_task

    transform_task >> load_task

