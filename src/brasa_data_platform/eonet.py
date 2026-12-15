"""Extracción de eventos naturales de NASA EONET: un día por corrida, a Parquet."""

from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl
import requests

EONET_URL = "https://eonet.gsfc.nasa.gov/api/v3/events"

# esquema fijo: así un día sin eventos tiene las mismas columnas que uno con muchos
EONET_SCHEMA = {
    "event_id": pl.Utf8,
    "title": pl.Utf8,
    "category_id": pl.Utf8,
    "category_title": pl.Utf8,
    "sources": pl.Utf8,
    "closed_at": pl.Utf8,
    "geometry_date": pl.Utf8,
    "geometry_type": pl.Utf8,
    "latitude": pl.Float64,
    "longitude": pl.Float64,
    "magnitude_value": pl.Float64,
    "magnitude_unit": pl.Utf8,
}


def to_eonet_bbox(firms_bbox: str) -> str:
    """Convierte la caja de FIRMS (O, S, E, N) al orden que pide EONET (O, N, E, S)."""
    west, south, east, north = firms_bbox.split(",")
    return ",".join([west, north, east, south])


def in_bbox(latitude: float, longitude: float, firms_bbox: str) -> bool:
    """Si el punto cae dentro de la caja, escrita en el orden de FIRMS (O, S, E, N)."""
    west, south, east, north = (float(value) for value in firms_bbox.split(","))
    return west <= longitude <= east and south <= latitude <= north


def fetch_events(day: date, bbox: str) -> list[dict]:
    """Trae los eventos con alguna geometría en el día pedido, estén abiertos o cerrados."""
    params = {"start": day.isoformat(), "end": day.isoformat(), "status": "all", "bbox": bbox}
    response = requests.get(EONET_URL, params=params, timeout=60)
    if response.status_code != 200:
        raise RuntimeError(f"EONET respondió {response.status_code}")
    return response.json()["events"]


def centroid(geometry: dict) -> tuple[float, float]:
    """(latitud, longitud) del punto, o el promedio de los vértices si es un polígono."""
    coordinates = geometry["coordinates"]
    if geometry["type"] == "Point":
        longitude, latitude = coordinates[:2]
        return float(latitude), float(longitude)
    if geometry["type"] != "Polygon":
        raise ValueError(f"geometría no soportada: {geometry['type']}")
    ring = coordinates[0]
    if ring[0] == ring[-1]:
        ring = ring[:-1]  # GeoJSON repite el primer vértice al final para cerrar el anillo
    longitude = sum(point[0] for point in ring) / len(ring)
    latitude = sum(point[1] for point in ring) / len(ring)
    return latitude, longitude


def flatten_events(events: list[dict], day: date, firms_bbox: str) -> pl.DataFrame:
    """Una fila por geometría del día pedido y dentro de la región; el resto queda afuera."""
    rows = []
    for event in events:
        category = event["categories"][0] if event["categories"] else {}
        sources = ",".join(source["id"] for source in event["sources"])
        for geometry in event["geometry"]:
            # la fecha de la geometría decide el día, así cada día se puede reprocesar solo
            if geometry["date"][:10] != day.isoformat():
                continue
            latitude, longitude = centroid(geometry)
            # el filtro bbox de EONET no es estricto: trae eventos que en algún momento tocaron
            # la región (icebergs antárticos, tormentas del Caribe); acá queda solo lo de adentro
            if not in_bbox(latitude, longitude, firms_bbox):
                continue
            magnitude = geometry.get("magnitudeValue")
            rows.append(
                {
                    "event_id": event["id"],
                    "title": event["title"],
                    "category_id": category.get("id"),
                    "category_title": category.get("title"),
                    "sources": sources,
                    "closed_at": event.get("closed"),
                    "geometry_date": geometry["date"],
                    "geometry_type": geometry["type"],
                    "latitude": latitude,
                    "longitude": longitude,
                    "magnitude_value": None if magnitude is None else float(magnitude),
                    "magnitude_unit": geometry.get("magnitudeUnit"),
                }
            )
    return pl.DataFrame(rows, schema=EONET_SCHEMA)


def add_metadata(df: pl.DataFrame, day: date) -> pl.DataFrame:
    """Agrega las columnas de auditoría: qué día se pidió y cuándo se cargó."""
    return df.with_columns(
        pl.lit(day).alias("_requested_date"),
        pl.lit(datetime.now(timezone.utc)).alias("_ingested_at"),
    )


def parquet_path(base: Path, day: date) -> Path:
    """Un archivo por día: reprocesar el día pisa el archivo en vez de duplicarlo."""
    return base / "eonet" / f"event_date={day.isoformat()}" / "data.parquet"


def write_parquet(df: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(path)
