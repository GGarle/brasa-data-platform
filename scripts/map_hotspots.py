"""Mapa de los focos de incendio de un mes: mapa de calor de toda la región y ranking de celdas.

Uso: uv run --env-file .env scripts/map_hotspots.py 2025-09 [cantidad]
Genera data/maps/hotspots_<mes>.html y lo abre en el navegador.
"""

import sys
import webbrowser
from pathlib import Path

import folium
from folium.plugins import HeatMap
from maps_common import FIRE_GRADIENT, add_non_fire_layer, legend_html, new_map, query, schema

# una celda de 0,25° con menos de 10 focos en todo el mes es ruido, no una zona que arde
MIN_MONTHLY_DETECTIONS = 10


def fetch_heat(month: str) -> list[tuple]:
    """Focos de incendio del mes agrupados en una grilla fina de 0,25° para el mapa de calor."""
    return query(
        f"""
        select round(f.latitude * 4) / 4, round(f.longitude * 4) / 4, count(*)
        from "{schema()}".fct_fire_detections f
        join "{schema()}".dim_date d on d.date_day = f.date_day
        join "{schema()}".dim_heat_source h on h.heat_source_id = f.heat_source_id
        where d.year_month = %s and coalesce(h.is_fire, true)
        group by 1, 2
        having count(*) >= %s
        """,
        (month, MIN_MONTHLY_DETECTIONS),
    )


def fetch_top_cells(month: str, top: int) -> list[tuple]:
    """Las celdas del ranking del mes, de la más afectada a la menos."""
    return query(
        f"""
        select rank_in_month, cell_label, lat_center, lon_center, detections, total_frp_mw
        from "{schema()}".mart_hotspots_monthly
        where year_month = %s and rank_in_month <= %s
        order by rank_in_month
        """,
        (month, top),
    )


def build_map(heat: list[tuple], top_cells: list[tuple], month: str) -> folium.Map:
    fire_map = new_map()

    # la raíz cuadrada levanta los valores medios para que no queden invisibles
    max_count = max(row[2] for row in heat)
    points = [[float(lat), float(lon), (count / max_count) ** 0.5] for lat, lon, count in heat]
    HeatMap(
        points, name="Focos de incendio", radius=9, blur=11, min_opacity=0.1, gradient=FIRE_GRADIENT
    ).add_to(fire_map)

    ranking = folium.FeatureGroup(name=f"Top {len(top_cells)} celdas de 1°")
    rows_html = ""
    for rank, label, lat, lon, detections, frp in top_cells:
        lat, lon = float(lat), float(lon)
        tooltip = f"#{rank} · celda {label}: {detections:,} focos, {float(frp):,.0f} MW de FRP"
        folium.Rectangle(
            bounds=[[lat - 0.5, lon - 0.5], [lat + 0.5, lon + 0.5]],
            color="#ffffff",
            weight=1.5,
            dash_array="4 4",
            fill=False,
            tooltip=tooltip,
        ).add_to(ranking)
        # el puesto del ranking, chico y en el centro de la celda
        badge = (
            "<div style='width:18px;height:18px;border-radius:9px;background:#ffffff;"
            "color:#212529;font:bold 11px sans-serif;text-align:center;line-height:18px;"
            f"box-shadow:0 0 3px #000'>{rank}</div>"
        )
        folium.Marker(
            [lat, lon], icon=folium.DivIcon(html=badge, icon_anchor=(9, 9)), tooltip=tooltip
        ).add_to(ranking)
        rows_html += (
            f"<tr><td><b>{rank}</b></td><td>{label}</td>"
            f"<td style='text-align:right'>{detections:,}</td>"
            f"<td style='text-align:right'>{float(frp):,.0f}</td></tr>"
        )
    ranking.add_to(fire_map)
    add_non_fire_layer(fire_map)
    folium.LayerControl(collapsed=False).add_to(fire_map)

    total = sum(row[2] for row in heat)
    panel = f"""
    <div style="position:fixed;top:12px;left:60px;z-index:9999;width:310px;background:#fff;
                padding:12px 14px;border-radius:10px;box-shadow:0 2px 8px rgba(0,0,0,.4);
                font:12px sans-serif;color:#212529">
      <div style="font-size:15px;font-weight:bold">Focos de incendio · {month}</div>
      <div style="margin:2px 0 8px;color:#495057">{total:,} detecciones de NASA FIRMS (VIIRS)</div>
      {legend_html()}
      <div style="font-weight:bold;margin-bottom:4px">Celdas de 1° con más focos</div>
      <table style="width:100%;border-collapse:collapse">
        <tr style="color:#495057"><td>#</td><td>celda</td>
          <td style="text-align:right">focos</td><td style="text-align:right">MW</td></tr>
        {rows_html}
      </table>
    </div>
    """
    fire_map.get_root().html.add_child(folium.Element(panel))
    return fire_map


def main() -> None:
    month = sys.argv[1] if len(sys.argv) > 1 else "2025-09"
    top = int(sys.argv[2]) if len(sys.argv) > 2 else 10
    heat = fetch_heat(month)
    if not heat:
        print(f"No hay focos de incendio para {month}")
        return
    path = Path("data/maps") / f"hotspots_{month}.html"
    path.parent.mkdir(parents=True, exist_ok=True)
    build_map(heat, fetch_top_cells(month, top), month).save(path)
    print(f"Mapa de {month} -> {path}")
    webbrowser.open(path.resolve().as_uri())


if __name__ == "__main__":
    main()
