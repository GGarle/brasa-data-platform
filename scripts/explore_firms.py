import io
import os
from pathlib import Path

import polars as pl
import requests

MAP_KEY = os.environ["FIRMS_MAP_KEY"]  # si falta en el .env, que falle acá y no más adelante
BASE_URL = "https://firms.modaps.eosdis.nasa.gov/api"
BBOX_SA = "-82,-56,-34,13"  # oeste, sur, este, norte: Sudamérica (incluye algo de mar)


def fetch_day(product: str, day: str) -> str:
    """Trae un día de un producto de FIRMS y devuelve el CSV como texto."""
    # el 1 es la cantidad de días: pedimos un día por llamada
    url = f"{BASE_URL}/area/csv/{MAP_KEY}/{product}/{BBOX_SA}/1/{day}"
    response = requests.get(url, timeout=60)
    response.raise_for_status()
    return response.text


def check_availability() -> str:
    """Pregunta a FIRMS qué rango de fechas tiene cada producto."""
    url = f"{BASE_URL}/data_availability/csv/{MAP_KEY}/ALL"
    response = requests.get(url, timeout=60)
    response.raise_for_status()
    return response.text


def save_parquet(csv_text: str, product: str, day: str) -> Path:
    """Convierte el CSV a Parquet y lo guarda en data/explore."""
    # acq_time como texto para no perder ceros adelante (ej: 0321)
    df = pl.read_csv(io.StringIO(csv_text), schema_overrides={"acq_time": pl.String})
    path = Path("data/explore") / f"{product}_{day}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)  # crea la carpeta si no existe
    df.write_parquet(path)
    print(f"{product} {day}: {df.height} filas, {path.stat().st_size / 1024:.0f} KB en Parquet")
    return path


if __name__ == "__main__":
    for product, day in [("VIIRS_NOAA20_SP", "2025-09-10"), ("VIIRS_NOAA20_NRT", "2026-12-01")]:
        save_parquet(fetch_day(product, day), product, day)
