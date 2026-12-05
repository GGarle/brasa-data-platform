"""Extracción diaria de FIRMS: un día por corrida, guardado en Parquet local (capa bronze)."""

import os
from pathlib import Path

import pendulum
from airflow.sdk import CronDataIntervalTimetable, dag, get_current_context, task

SENSORS = ["NOAA20", "NOAA21"]
BBOX_SA = "-82,-56,-34,13"  # oeste, sur, este, norte: Sudamérica (incluye algo de mar)
DATA_DIR = Path("/opt/airflow/data")  # volumen montado: ./data en la máquina local


@dag(
    # intervalo de 06:00 a 06:00 UTC: cada corrida procesa el día en que empieza su intervalo
    # y se ejecuta al cerrarlo, cuando NASA ya publicó casi todo el NRT de ese día (~3 h de demora)
    schedule=CronDataIntervalTimetable("0 6 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,  # el histórico se carga con backfill a pedido, no al activar el DAG
    max_active_runs=3,  # en un backfill, hasta 3 días en paralelo
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=5)},
    tags=["firms", "bronze"],
)
def firms_daily():
    @task
    def get_availability() -> dict[str, list[str]]:
        """Consulta una vez por corrida qué fechas tiene publicadas NASA para cada producto."""
        from brasa_data_platform.firms import fetch_availability

        return fetch_availability(os.environ["FIRMS_MAP_KEY"])

    @task
    def extract_sensor(sensor: str, availability: dict[str, list[str]]) -> str:
        """Trae el día de la corrida para un sensor y lo guarda en Parquet."""
        from brasa_data_platform.firms import (
            add_metadata,
            choose_product,
            fetch_day,
            parquet_path,
            parse_firms_csv,
            write_parquet,
        )

        # el día a procesar sale del intervalo de la corrida, no de la fecha de hoy:
        # así una corrida de backfill del 2025-03-10 trae exactamente ese día
        day = get_current_context()["data_interval_start"].date()
        product = choose_product(sensor, day, availability)
        csv_text = fetch_day(os.environ["FIRMS_MAP_KEY"], product, BBOX_SA, day)
        df = add_metadata(parse_firms_csv(csv_text), product, day)
        path = parquet_path(DATA_DIR, sensor, day)
        write_parquet(df, path)
        print(f"{sensor} {day}: {df.height} filas de {product} -> {path}")
        return str(path)

    availability = get_availability()
    # una tarea por sensor, en paralelo; las dos reciben la misma disponibilidad
    extract_sensor.partial(availability=availability).expand(sensor=SENSORS)


firms_daily()
