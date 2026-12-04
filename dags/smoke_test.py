"""DAG de prueba: verifica que Airflow ve el código de src/ y las librerías de la imagen."""

import pendulum
from airflow.sdk import dag, task


@dag(
    schedule=None,  # sin horario: solo se dispara a mano desde la UI
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    tags=["test"],
)
def smoke_test():
    @task
    def check_env() -> None:
        # imports adentro de la tarea: Airflow lee este archivo cada pocos segundos
        # y los imports pesados arriba de todo frenan ese parseo
        import os

        import polars as pl

        from brasa_data_platform.transform import add_acq_datetime

        df = pl.DataFrame({"acq_date": ["2025-09-10"], "acq_time": ["321"]})
        print(add_acq_datetime(df))
        print("Polars", pl.__version__)
        # se chequea que la key exista, nunca se imprime su valor
        print("FIRMS_MAP_KEY cargada:", "FIRMS_MAP_KEY" in os.environ)

    check_env()


smoke_test()
