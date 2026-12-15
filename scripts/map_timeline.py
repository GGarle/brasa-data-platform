"""Animación día por día de los focos de incendio, con reproducir, pausar y elegir el día.

Uso: uv run --env-file .env scripts/map_timeline.py 2025-08-01 2025-10-31
Genera data/maps/timeline_<desde>_<hasta>.html y lo abre en el navegador.
"""

import sys
import webbrowser
from collections import defaultdict
from pathlib import Path

import folium
from folium.plugins import HeatMapWithTime
from maps_common import FIRE_GRADIENT, add_non_fire_layer, legend_html, new_map, query, schema

# una celda de 0,25° con 1 o 2 focos en un día es ruido; desde 3 ya es una zona que arde
MIN_DAILY_DETECTIONS = 3


def fetch_daily_heat(date_from: str, date_to: str) -> list[tuple]:
    """Focos de incendio por día, agrupados en una grilla de 0,25°."""
    return query(
        f"""
        select f.date_day, round(f.latitude * 4) / 4, round(f.longitude * 4) / 4, count(*)
        from "{schema()}".fct_fire_detections f
        join "{schema()}".dim_heat_source h on h.heat_source_id = f.heat_source_id
        where f.date_day between %s and %s and coalesce(h.is_fire, true)
        group by 1, 2, 3
        having count(*) >= %s
        order by 1
        """,
        (date_from, date_to, MIN_DAILY_DETECTIONS),
    )


def build_timeline(rows: list[tuple], date_from: str, date_to: str) -> folium.Map:
    # el peso se compara con el máximo de todo el período (un día flojo se ve flojo);
    # la raíz cuadrada levanta los valores medios para que no queden invisibles
    max_count = max(row[3] for row in rows)
    by_day = defaultdict(list)
    for day, lat, lon, count in rows:
        by_day[str(day)].append([float(lat), float(lon), (count / max_count) ** 0.5])
    days = sorted(by_day)

    timeline = new_map()
    HeatMapWithTime(
        [by_day[day] for day in days],
        index=days,
        name="Focos de incendio por día",
        radius=9,
        min_opacity=0.1,
        max_opacity=0.9,
        gradient=FIRE_GRADIENT,
        use_local_extrema=False,
        auto_play=False,
        speed_step=0.5,
        position="bottomleft",
    ).add_to(timeline)
    add_non_fire_layer(timeline)
    folium.LayerControl(collapsed=False).add_to(timeline)

    total = sum(row[3] for row in rows)
    panel = f"""
    <div style="position:fixed;top:12px;left:60px;z-index:9999;width:310px;background:#fff;
                padding:12px 14px;border-radius:10px;box-shadow:0 2px 8px rgba(0,0,0,.4);
                font:12px sans-serif;color:#212529">
      <div style="font-size:15px;font-weight:bold">Focos de incendio día por día</div>
      <div style="margin:2px 0 8px;color:#495057">{date_from} a {date_to} · {len(days)} días ·
        {total:,} detecciones de NASA FIRMS (VIIRS)</div>
      {legend_html()}
      <div style="color:#495057">Abajo a la izquierda: ▶ reproduce, ⏸ pausa y la barra elige
        el día. Con + y − se ajusta la velocidad.</div>
    </div>
    """
    timeline.get_root().html.add_child(folium.Element(panel))
    return timeline


def main() -> None:
    date_from = sys.argv[1] if len(sys.argv) > 1 else "2025-08-01"
    date_to = sys.argv[2] if len(sys.argv) > 2 else "2025-10-31"
    rows = fetch_daily_heat(date_from, date_to)
    if not rows:
        print(f"No hay focos de incendio entre {date_from} y {date_to}")
        return
    path = Path("data/maps") / f"timeline_{date_from}_{date_to}.html"
    path.parent.mkdir(parents=True, exist_ok=True)
    build_timeline(rows, date_from, date_to).save(path)
    print(f"Animación de {date_from} a {date_to} -> {path}")
    webbrowser.open(path.resolve().as_uri())


if __name__ == "__main__":
    main()
