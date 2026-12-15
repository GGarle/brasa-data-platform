"""Carga a Redshift: conexión, tabla raw y carga idempotente de un sensor y un día."""

import os
from datetime import date

import polars as pl
import redshift_connector

RAW_TABLE = "raw_firms_detections"
BATCH_SIZE = 1000  # filas por INSERT: menos viajes al servidor, sin pasar el límite de parámetros

# capa bronze: los datos como vinieron (fechas y horas como texto); los tipos finales van en dbt
RAW_DDL = """
create table if not exists {table} (
    sensor           varchar(10)  not null,
    latitude         double precision,
    longitude        double precision,
    bright_ti4       double precision,
    scan             double precision,
    track            double precision,
    acq_date         varchar(10),
    acq_time         varchar(4),
    satellite        varchar(10),
    instrument       varchar(10),
    confidence       varchar(10),
    version          varchar(20),
    bright_ti5       double precision,
    frp              double precision,
    daynight         varchar(1),
    type             integer,
    _source_product  varchar(30),
    _requested_date  date         not null,
    _ingested_at     timestamptz
)
sortkey (_requested_date)
"""


def qualified(schema: str, table: str) -> str:
    """Nombre completo de la tabla. Va entre comillas porque el schema empieza con un número."""
    return f'"{schema}"."{table}"'


def build_insert(table: str, columns: list[str], n_rows: int) -> str:
    """Arma un INSERT de varias filas: INSERT INTO t (a, b) VALUES (%s, %s), (%s, %s), ..."""
    row = "(" + ", ".join(["%s"] * len(columns)) + ")"
    return f"insert into {table} ({', '.join(columns)}) values " + ", ".join([row] * n_rows)


def get_connection() -> redshift_connector.Connection:
    """Abre la conexión con los datos del entorno (.env)."""
    return redshift_connector.connect(
        host=os.environ["REDSHIFT_HOST"],
        port=int(os.environ["REDSHIFT_PORT"]),
        database=os.environ["REDSHIFT_DB"],
        user=os.environ["REDSHIFT_USER"],
        password=os.environ["REDSHIFT_PASSWORD"],
    )


def create_raw_table(conn, schema: str) -> None:
    """Crea la tabla raw si no existe (se puede correr siempre, no pisa datos)."""
    cursor = conn.cursor()
    cursor.execute(RAW_DDL.format(table=qualified(schema, RAW_TABLE)))
    conn.commit()


def load_day(conn, schema: str, df: pl.DataFrame, sensor: str, day: date) -> int:
    """Reemplaza en Redshift el sensor y el día: DELETE + INSERT en una sola transacción."""
    table = qualified(schema, RAW_TABLE)
    df = df.with_columns(pl.lit(sensor).alias("sensor"))
    columns = df.columns
    rows = df.rows()
    cursor = conn.cursor()
    try:
        # si algo falla en el medio, el rollback deja la tabla como estaba (nunca un día a medias)
        cursor.execute(
            f"delete from {table} where sensor = %s and _requested_date = %s", (sensor, day)
        )
        for start in range(0, len(rows), BATCH_SIZE):
            batch = rows[start : start + BATCH_SIZE]
            params = [value for row in batch for value in row]
            cursor.execute(build_insert(table, columns, len(batch)), params)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return len(rows)


# --- EONET ---------------------------------------------------------------------------------

EONET_TABLE = "raw_eonet_events"

# capa raw: fechas como texto, tal como vienen de la API; los tipos finales van en dbt
EONET_DDL = """
create table if not exists {table} (
    event_id varchar(32) not null,
    title varchar(512),
    category_id varchar(64),
    category_title varchar(128),
    sources varchar(256),
    closed_at varchar(32),
    geometry_date varchar(32) not null,
    geometry_type varchar(16),
    latitude double precision,
    longitude double precision,
    magnitude_value double precision,
    magnitude_unit varchar(32),
    _requested_date date not null,
    _ingested_at timestamptz
)
sortkey (_requested_date)
"""


def create_eonet_table(conn, schema: str) -> None:
    """Crea la tabla raw de EONET si no existe."""
    cursor = conn.cursor()
    cursor.execute(EONET_DDL.format(table=qualified(schema, EONET_TABLE)))
    conn.commit()


def load_eonet_day(conn, schema: str, df, day) -> int:
    """Reemplaza un día de EONET: DELETE del día + INSERT en lotes, en una sola transacción."""
    table = qualified(schema, EONET_TABLE)
    columns = df.columns
    rows = df.rows()
    cursor = conn.cursor()
    try:
        cursor.execute(f"delete from {table} where _requested_date = %s", (day,))
        for start in range(0, len(rows), BATCH_SIZE):
            batch = rows[start : start + BATCH_SIZE]
            params = [value for row in batch for value in row]
            cursor.execute(build_insert(table, columns, len(batch)), params)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return len(rows)
