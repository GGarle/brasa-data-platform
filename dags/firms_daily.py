"""Pipeline diario de FIRMS: un día por corrida, a Parquet local y a Redshift (capa bronze)."""

import os
from pathlib import Path

import pendulum
from airflow.sdk import CronDataIntervalTimetable, dag, get_current_context, task

# valores por defecto; se pueden cambiar sin tocar código con las Airflow Variables
# firms_sensors (lista JSON) y firms_bbox (texto), desde Admin > Variables en la interfaz
DEFAULT_SENSORS = ["NOAA20", "NOAA21"]
DEFAULT_BBOX = "-82,-56,-34,13"  # oeste, sur, este, norte: Sudamérica (incluye algo de mar)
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
    def get_sensors() -> list[str]:
        """Lee qué sensores procesar de la Variable firms_sensors (si no existe, los de siempre)."""
        from airflow.sdk import Variable

        return Variable.get("firms_sensors", default=DEFAULT_SENSORS, deserialize_json=True)

    @task
    def extract_sensor(sensor: str, availability: dict[str, list[str]]) -> dict[str, str]:
        """Trae el día de la corrida para un sensor y lo guarda en Parquet."""
        from airflow.sdk import Variable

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
        bbox = Variable.get("firms_bbox", default=DEFAULT_BBOX)
        csv_text = fetch_day(os.environ["FIRMS_MAP_KEY"], product, bbox, day)
        df = add_metadata(parse_firms_csv(csv_text), product, day)
        path = parquet_path(DATA_DIR, sensor, day)
        write_parquet(df, path)
        print(f"{sensor} {day}: {df.height} filas de {product} -> {path}")
        return {"sensor": sensor, "path": str(path)}

    @task
    def create_table() -> None:
        """Crea la tabla raw en Redshift si no existe; corre en paralelo a la extracción."""
        from brasa_data_platform.redshift import create_raw_table, get_connection

        conn = get_connection()
        try:
            create_raw_table(conn, os.environ["REDSHIFT_SCHEMA"])
        finally:
            conn.close()

    @task
    def load_sensor(extracted: dict[str, str]) -> None:
        """Lee el Parquet del sensor y lo carga en Redshift, reemplazando ese día."""
        import polars as pl

        from brasa_data_platform.redshift import get_connection, load_day

        day = get_current_context()["data_interval_start"].date()
        df = pl.read_parquet(extracted["path"])
        conn = get_connection()
        try:
            rows = load_day(conn, os.environ["REDSHIFT_SCHEMA"], df, extracted["sensor"], day)
        finally:
            conn.close()
        print(f"{extracted['sensor']} {day}: {rows} filas cargadas en Redshift")

    availability = get_availability()
    # una tarea por sensor, en paralelo; las dos reciben la misma disponibilidad
    extracted = extract_sensor.partial(availability=availability).expand(sensor=get_sensors())
    # una carga por cada extracción; espera además a que la tabla exista
    create_table() >> load_sensor.expand(extracted=extracted)


firms_daily()
