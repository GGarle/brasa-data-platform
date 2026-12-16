"""Arma la app de Brasa: un solo HTML con las vistas directiva, analítica y operativa.

Uso: uv run --env-file .env scripts/build_app.py 2026-08-01 2026-11-30
Genera data/app/brasa_<desde>_<hasta>.html y lo abre en el navegador.
Los datos van dentro del archivo: se abre sin servidor y sin conexión a Redshift.
"""

import json
import sys
import webbrowser
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

from maps_common import query, schema

TEMPLATE = Path(__file__).with_name("app_template.html")

# una celda de 0,25° con 1 o 2 focos en un día es ruido; desde 3 ya es una zona que arde
MIN_DAILY_DETECTIONS = 3

# para la capa que no es incendio: solo fuentes persistentes, no detecciones sueltas
MIN_NON_FIRE_DAYS = 10
MIN_NON_FIRE_DETECTIONS = 20


def fetch_heat(date_from: str, date_to: str) -> list[tuple]:
    """Focos de incendio por día en una grilla de 0,25°, con su potencia (FRP) sumada."""
    return query(
        f"""
        select f.date_day, round(f.latitude * 4) / 4, round(f.longitude * 4) / 4,
               count(*), sum(f.frp_mw)
        from "{schema()}".fct_fire_detections f
        join "{schema()}".dim_heat_source h on h.heat_source_id = f.heat_source_id
        where f.date_day between %s and %s and coalesce(h.is_fire, true)
        group by 1, 2, 3
        having count(*) >= %s
        """,
        (date_from, date_to, MIN_DAILY_DETECTIONS),
    )


def fetch_daily() -> list[tuple]:
    """Totales por día de todo lo cargado, para comparar contra el año anterior."""
    return query(
        f"""
        select f.date_day, count(*),
               sum(case when coalesce(h.is_fire, true) then 1 else 0 end),
               sum(f.frp_mw)
        from "{schema()}".fct_fire_detections f
        join "{schema()}".dim_heat_source h on h.heat_source_id = f.heat_source_id
        group by 1
        order by 1
        """
    )


def fetch_top() -> list[tuple]:
    """Las 10 celdas con más focos de incendio de cada mes."""
    return query(
        f"""
        select year_month, rank_in_month, cell_label, lat_center, lon_center,
               detections, days_with_detections, total_frp_mw
        from "{schema()}".mart_hotspots_monthly
        where rank_in_month <= 10
        order by 1, 2
        """
    )


def fetch_non_fire() -> list[tuple]:
    return query(
        f"""
        select heat_source, cell_label, lat_center, lon_center, detections, days_with_detections
        from "{schema()}".mart_heat_sources
        where heat_source in ('volcán', 'fuente fija', 'offshore')
          and days_with_detections >= %s and detections >= %s
        """,
        (MIN_NON_FIRE_DAYS, MIN_NON_FIRE_DETECTIONS),
    )


def fetch_events() -> list[tuple]:
    """Incendios de EONET con su última posición y las detecciones FIRMS de su celda."""
    return query(
        f"""
        select e.event_id, e.title, e.is_open, e.last_latitude, e.last_longitude,
               cast(e.last_geometry_ts_utc as date), m.area_ha, m.firms_detections
        from "{schema()}".mart_events_with_hotspots m
        join "{schema()}".dim_event e on e.event_id = m.event_id
        """
    )


def plain(value):
    """Lo que devuelve Redshift (Decimal, date) pasado a tipos que entiende JSON."""
    if isinstance(value, Decimal):
        return round(float(value), 2)
    if isinstance(value, date):
        return value.isoformat()
    return value


def build_data(date_from: str, date_to: str) -> dict:
    start, end = date.fromisoformat(date_from), date.fromisoformat(date_to)
    days = [(start + timedelta(n)).isoformat() for n in range((end - start).days + 1)]
    position = {day: i for i, day in enumerate(days)}
    heat = [
        [position[plain(day)], plain(lat), plain(lon), count, plain(frp)]
        for day, lat, lon, count, frp in fetch_heat(date_from, date_to)
    ]
    return {
        "period": {"from": date_from, "to": date_to},
        "days": days,
        "heat": heat,
        "daily": [[plain(v) for v in row] for row in fetch_daily()],
        "top": [[plain(v) for v in row] for row in fetch_top()],
        "nonfire": [[plain(v) for v in row] for row in fetch_non_fire()],
        "events": [[plain(v) for v in row] for row in fetch_events()],
    }


def render(data: dict) -> str:
    # separators compactos: el archivo pesa bastante menos con decenas de miles de filas
    payload = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    return TEMPLATE.read_text(encoding="utf-8").replace("/*DATOS*/null", payload)


def main() -> None:
    date_from = sys.argv[1] if len(sys.argv) > 1 else "2026-08-01"
    date_to = sys.argv[2] if len(sys.argv) > 2 else "2026-11-30"
    data = build_data(date_from, date_to)
    if not data["heat"]:
        print(f"No hay focos de incendio entre {date_from} y {date_to}")
        return
    path = Path("data/app") / f"brasa_{date_from}_{date_to}.html"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(render(data), encoding="utf-8")
    print(f"App de {date_from} a {date_to} -> {path}")
    webbrowser.open(path.resolve().as_uri())


if __name__ == "__main__":
    main()
