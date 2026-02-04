from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime


hook = PostgresHook(postgres_conn_id="pg")

SQL_STATEMENTS = [

    """CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    name TEXT,
    email TEXT
);""",

    """CREATE TABLE products (
    id SERIAL PRIMARY KEY,
    name TEXT,
    price INT,
    category TEXT
);""",

    """CREATE TABLE sales (
    id SERIAL,
    user_id INT,
    product_id INT,
    quantity INT,
    purchase_timestamp TIMESTAMP
);""",

]


def run_sql(sql):
    hook.run(sql)

with DAG(
    dag_id="generated_sql_create_tables",
    start_date=datetime(2026, 2, 4),
    schedule_interval="@daily",
    catchup=False,
    tags=["sql-auto"]
) as dag:

    task_0 = PythonOperator(
        task_id="sql_0",
        python_callable=run_sql,
        op_args=[SQL_STATEMENTS[0]]
    )

    task_1 = PythonOperator(
        task_id="sql_1",
        python_callable=run_sql,
        op_args=[SQL_STATEMENTS[1]]
    )

    task_2 = PythonOperator(
        task_id="sql_2",
        python_callable=run_sql,
        op_args=[SQL_STATEMENTS[2]]
    )


