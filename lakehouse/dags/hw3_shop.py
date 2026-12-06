from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path("/opt/hw3/sql")
TRINO_CONN_ID = "trino_shop"


def read_sql(file_name, day=None):
    sql = (SQL_DIR / file_name).read_text(encoding="utf-8")
    if day is not None:
        sql = sql.replace("{{ ds }}", day)
    return sql


def run_sql(file_name, day=None):
    hook = TrinoHook(trino_conn_id=TRINO_CONN_ID)
    hook.run(read_sql(file_name, day), split_statements=True)


@dag(
    dag_id="hw3_shop",
    schedule="@daily",
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),
    catchup=True,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
)
def hw3_shop():
    @task
    def staging():
        run_sql("staging.sql")

    @task
    def intermediate():
        run_sql("intermediate.sql")

    @task
    def facts():
        day = get_current_context()["ds"]
        run_sql("facts.sql", day)

    @task
    def dimensions():
        run_sql("dimensions.sql")

    @task
    def check():
        day = get_current_context()["ds"]
        hook = TrinoHook(trino_conn_id=TRINO_CONN_ID)
        issues = hook.get_records(read_sql("check_day.sql", day))
        if issues:
            raise ValueError(f"Проверка за {day} не пройдена: {issues}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()


hw3_shop()
