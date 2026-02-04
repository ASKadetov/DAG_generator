from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime


hook = PostgresHook(postgres_conn_id="pg")

SQL_STATEMENTS = [

    """INSERT INTO users (name, email) VALUES
    ('Alice', 'alice@example.com'),
    ('Bob', 'bob@example.com'),
    ('Charlie', 'charlie@example.com');""",

    """INSERT INTO products (name, price, category) VALUES
    ('Laptop', 1200, 'electronics'),
    ('Phone', 800, 'electronics'),
    ('Book', 20, 'education');""",

    """INSERT INTO sales (user_id, product_id, quantity, purchase_timestamp) VALUES
    (1, 1, 1, now()),
    (2, 2, 2, now()),
    (3, 3, 3, now());""",

    """UPDATE users
SET email = 'alice.new@example.com'
WHERE name = 'Alice';""",

]


def run_sql(sql):
    hook.run(sql)

with DAG(
    dag_id="generated_sql_fill_and_update_tables",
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

    task_3 = PythonOperator(
        task_id="sql_3",
        python_callable=run_sql,
        op_args=[SQL_STATEMENTS[3]]
    )




    task_0 >> task_1

    task_1 >> task_2

    task_2 >> task_3

