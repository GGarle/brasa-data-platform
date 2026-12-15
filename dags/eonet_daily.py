"""Pipeline diario de EONET: los eventos naturales de un día, a Parquet y a Redshift (bronze)."""

import logging
import os
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import CronDataIntervalTimetable, dag, get_current_context, task

log = logging.getLogger(__name__)

DEFAULT_BBOX = "-82,-56,-34,13"  # la misma caja que FIRMS, en el orden de FIRMS
DATA_DIR = Path("/opt/airflow/data")  # volumen montado: ./data en la máquina local


@dag(
    # mismo horario e intervalo que firms_daily: cada corrida procesa el día en que empieza
    schedule=CronDataIntervalTimetable("0 6 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,  # el histórico se carga con backfill a pedido
    max_active_runs=3,
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=5)},
    tags=["eonet", "bronze"],
)
def eonet_daily():
    @task
    def extract() -> dict[str, str]:
        """Trae los eventos del día de la corrida y guarda sus geometrías en Parquet."""
        from airflow.sdk import Variable

        from brasa_data_platform.eonet import (
            add_metadata,
            fetch_events,
            flatten_events,
            parquet_path,
            to_eonet_bbox,
            write_parquet,
        )

        day = get_current_context()["data_interval_start"].date()
        # la región sale de la misma Variable que usa FIRMS, así las dos fuentes cubren lo mismo
        firms_bbox = Variable.get("firms_bbox", default=DEFAULT_BBOX)
        events = fetch_events(day, to_eonet_bbox(firms_bbox))
        df = add_metadata(flatten_events(events, day, firms_bbox), day)
        path = parquet_path(DATA_DIR, day)
        write_parquet(df, path)
        log.info("%s: %s eventos, %s geometrías del día -> %s", day, len(events), df.height, path)
        return {"path": str(path)}

    @task
    def validate_parquet(extracted: dict[str, str]) -> dict[str, str]:
        """Revisa el Parquet: sin nulos en las columnas clave y todo del día pedido."""
        import polars as pl

        day = get_current_context()["data_interval_start"].date()
        df = pl.read_parquet(extracted["path"])
        # a diferencia de FIRMS, un día sin eventos reportados es posible: se avisa y se sigue
        if df.height == 0:
            log.warning("%s: EONET no tiene eventos para este día", day)
            return extracted
        key_columns = ["event_id", "geometry_date", "latitude", "longitude"]
        if any(df.select(pl.col(key_columns).null_count()).row(0)):
            raise ValueError(f"{day}: hay nulos en el evento, la fecha o las coordenadas")
        other_days = df.filter(~pl.col("geometry_date").str.starts_with(str(day))).height
        if other_days:
            raise ValueError(f"{day}: {other_days} geometrías son de otro día")
        log.info("%s: Parquet válido, %s geometrías", day, df.height)
        return extracted

    # una sola a la vez entre todas las corridas: dos CREATE TABLE simultáneos chocan en Redshift
    @task(max_active_tis_per_dag=1)
    def create_table() -> None:
        """Crea la tabla raw de EONET en Redshift si no existe."""
        from brasa_data_platform.redshift import create_eonet_table, get_connection

        conn = get_connection()
        try:
            create_eonet_table(conn, os.environ["REDSHIFT_SCHEMA"])
        finally:
            conn.close()

    @task
    def load(extracted: dict[str, str]) -> int:
        """Carga el Parquet en Redshift reemplazando el día, aunque venga vacío."""
        import polars as pl

        from brasa_data_platform.redshift import get_connection, load_eonet_day

        day = get_current_context()["data_interval_start"].date()
        df = pl.read_parquet(extracted["path"])
        conn = get_connection()
        try:
            rows = load_eonet_day(conn, os.environ["REDSHIFT_SCHEMA"], df, day)
        finally:
            conn.close()
        log.info("%s: %s geometrías cargadas en Redshift", day, rows)
        return df.height

    @task
    def validate_load(expected: int) -> None:
        """Cuenta en Redshift las filas del día y las compara con las del Parquet."""
        from brasa_data_platform.redshift import EONET_TABLE, get_connection, qualified

        day = get_current_context()["data_interval_start"].date()
        table = qualified(os.environ["REDSHIFT_SCHEMA"], EONET_TABLE)
        conn = get_connection()
        try:
            cursor = conn.cursor()
            cursor.execute(f"select count(*) from {table} where _requested_date = %s", (day,))
            in_redshift = cursor.fetchone()[0]
        finally:
            conn.close()
        if in_redshift != expected:
            raise ValueError(f"{day}: {in_redshift} filas en Redshift y {expected} en el Parquet")
        log.info("%s: carga verificada, %s filas", day, in_redshift)

    @task.short_circuit
    def should_trigger_dbt() -> bool:
        """En un backfill no dispara dbt por cada día: se corre una sola vez al terminar."""
        return get_current_context()["dag_run"].run_type != "backfill"

    validated = validate_parquet(extract())
    loaded = load(validated)
    create_table() >> loaded
    checked = validate_load(loaded)
    trigger = TriggerDagRunOperator(task_id="trigger_dbt", trigger_dag_id="dbt_transform")
    checked >> should_trigger_dbt() >> trigger


eonet_daily()
