"""Extracción de FIRMS (NASA): disponibilidad, elección de producto, descarga y Parquet."""

import io
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl
import requests

BASE_URL = "https://firms.modaps.eosdis.nasa.gov/api"
TIMEOUT_SECONDS = 60

# esquema fijo: así un día sin detecciones (CSV con solo encabezado) o un día NRT
# (que no trae 'type') generan un Parquet con las mismas columnas y tipos que el resto
FIRMS_SCHEMA = {
    "latitude": pl.Float64,
    "longitude": pl.Float64,
    "bright_ti4": pl.Float64,
    "scan": pl.Float64,
    "track": pl.Float64,
    "acq_date": pl.String,
    "acq_time": pl.String,  # HHMM sin ceros adelante (321 = 03:21): se deja como texto
    "satellite": pl.String,
    "instrument": pl.String,
    "confidence": pl.String,  # en VIIRS es l / n / h (baja, nominal, alta)
    "version": pl.String,
    "bright_ti5": pl.Float64,
    "frp": pl.Float64,
    "daynight": pl.String,
    "type": pl.Int64,  # solo viene en SP
}


def _get(url: str) -> str:
    """Hace el GET y devuelve el texto. El error no incluye la URL porque la URL lleva la key."""
    response = requests.get(url, timeout=TIMEOUT_SECONDS)
    if not response.ok:
        raise RuntimeError(f"FIRMS respondió {response.status_code}")
    return response.text


def fetch_availability(map_key: str) -> dict[str, list[str]]:
    """Rango de fechas publicado por NASA para cada producto: {producto: [desde, hasta]}."""
    df = pl.read_csv(io.StringIO(_get(f"{BASE_URL}/data_availability/csv/{map_key}/ALL")))
    return {row["data_id"]: [row["min_date"], row["max_date"]] for row in df.iter_rows(named=True)}


def choose_product(sensor: str, day: date, availability: dict[str, list[str]]) -> str:
    """Elige SP (definitivo) si cubre el día; si no, NRT (rápido). Falla si ninguno lo cubre."""
    for product in (f"VIIRS_{sensor}_SP", f"VIIRS_{sensor}_NRT"):
        if product in availability:
            first, last = (date.fromisoformat(d) for d in availability[product])
            if first <= day <= last:
                return product
    raise ValueError(f"FIRMS todavía no publicó datos de {sensor} para {day}")


def fetch_day(map_key: str, product: str, bbox: str, day: date) -> str:
    """Trae un día de un producto (DAY_RANGE=1) y devuelve el CSV como texto."""
    return _get(f"{BASE_URL}/area/csv/{map_key}/{product}/{bbox}/1/{day.isoformat()}")


def parse_firms_csv(csv_text: str) -> pl.DataFrame:
    """Pasa el CSV a DataFrame con el esquema fijo, venga de SP, NRT o vacío."""
    df = pl.read_csv(io.StringIO(csv_text), schema_overrides=FIRMS_SCHEMA)
    # las columnas que no vinieron (ej: 'type' en NRT) se agregan vacías
    missing = [
        pl.lit(None, dtype=dtype).alias(col)
        for col, dtype in FIRMS_SCHEMA.items()
        if col not in df.columns
    ]
    return df.with_columns(missing).select(list(FIRMS_SCHEMA))


def add_metadata(df: pl.DataFrame, product: str, day: date) -> pl.DataFrame:
    """Agrega columnas de auditoría: de qué producto vino, qué día se pidió y cuándo se trajo."""
    return df.with_columns(
        pl.lit(product).alias("_source_product"),
        pl.lit(day).alias("_requested_date"),
        pl.lit(datetime.now(timezone.utc)).alias("_ingested_at"),
    )


def parquet_path(base_dir: Path, sensor: str, day: date) -> Path:
    """Ruta del Parquet de un sensor y un día."""
    # se particiona por sensor y no por producto: si el día se recarga cuando sale el SP,
    # el archivo nuevo pisa al NRT anterior y no quedan duplicados
    return base_dir / "firms" / f"sensor={sensor}" / f"acq_date={day.isoformat()}" / "data.parquet"


def write_parquet(df: pl.DataFrame, path: Path) -> None:
    """Escribe el Parquet; si ya existía lo reemplaza (idempotente)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(path)
