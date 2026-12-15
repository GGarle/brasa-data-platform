"""Transforma la capa raw en staging y marts con dbt; lo dispara firms_daily tras cada carga."""

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

DBT_BIN = "/opt/dbt-venv/bin/dbt"
DBT_DIR = "/opt/airflow/dbt"

# target y logs de dbt quedan dentro del contenedor, así no se mezclan con las corridas locales
DBT_ENV = {"DBT_TARGET_PATH": "/tmp/dbt/target", "DBT_LOG_PATH": "/tmp/dbt/logs"}


def dbt_build(layer: str) -> str:
    # buildable: solo corre los tests cuyos modelos ya se construyeron en este paso o antes
    return (
        f"{DBT_BIN} build --project-dir {DBT_DIR} --profiles-dir {DBT_DIR} "
        f"--select {layer} --indirect-selection buildable"
    )


@dag(
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["dbt", "silver", "gold"],
)
def dbt_transform():
    staging = BashOperator(
        task_id="build_staging",
        bash_command=dbt_build("staging"),
        env=DBT_ENV,
        append_env=True,
    )
    # el snapshot guarda la historia de cada evento (SCD2); los marts leen su versión vigente
    snapshots = BashOperator(
        task_id="build_snapshots",
        bash_command=dbt_build("resource_type:snapshot"),
        env=DBT_ENV,
        append_env=True,
    )
    marts = BashOperator(
        task_id="build_marts",
        bash_command=dbt_build("marts"),
        env=DBT_ENV,
        append_env=True,
    )
    staging >> snapshots >> marts


dbt_transform()
