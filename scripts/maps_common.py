"""Piezas que comparten los mapas: fondos, colores, consultas y la capa de calor que no es fuego."""

import os

import folium

# mapas base de Esri: se pueden usar sin clave y también desde un archivo local
ESRI = "https://server.arcgisonline.com/ArcGIS/rest/services/{}/MapServer/tile/{{z}}/{{y}}/{{x}}"

# colores de fuego que arrancan en naranja: un amarillo pálido se confunde con la vegetación
FIRE_GRADIENT = {0.2: "#fd8d3c", 0.45: "#fc4e2a", 0.7: "#e31a1c", 1: "#800026"}

# colores de las fuentes de calor que no son incendios
NON_FIRE_COLORS = {"volcán": "#be4bdb", "fuente fija": "#22b8cf", "offshore": "#4c6ef5"}

# FIRMS llama "offshore" al tipo 3, pero incluye ríos, lagos y represas, no solo el mar
NON_FIRE_LABELS = {"volcán": "volcán", "fuente fija": "fuente fija", "offshore": "sobre agua"}


def schema() -> str:
    return os.environ["REDSHIFT_SCHEMA"]


def query(sql: str, params: tuple = ()) -> list[tuple]:
    from brasa_data_platform.redshift import get_connection

    conn = get_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(sql, params)
        return cursor.fetchall()
    finally:
        conn.close()


def new_map() -> folium.Map:
    """Mapa centrado en Sudamérica, con fondo oscuro (el que se ve al abrir) y satélite."""
    base = folium.Map(location=[-12, -58], zoom_start=5, tiles=None)
    folium.TileLayer(
        ESRI.format("Canvas/World_Dark_Gray_Base"), attr="Esri", name="Mapa oscuro"
    ).add_to(base)
    folium.TileLayer(ESRI.format("World_Imagery"), attr="Esri", name="Satélite").add_to(base)
    return base


def add_non_fire_layer(base: folium.Map) -> None:
    """Volcanes, fuentes fijas y detecciones sobre agua: calor que no es incendio, aparte."""
    rows = query(
        f"""
        select heat_source, cell_label, lat_center, lon_center, detections, days_with_detections
        from "{schema()}".mart_heat_sources
        where heat_source in ('volcán', 'fuente fija', 'offshore') and days_with_detections >= 5
        """
    )
    layer = folium.FeatureGroup(name="Calor que no es incendio")
    for source, label, lat, lon, detections, days in rows:
        name = NON_FIRE_LABELS[source]
        folium.CircleMarker(
            [float(lat), float(lon)],
            radius=6,
            color="#ffffff",
            weight=1,
            fill=True,
            fill_color=NON_FIRE_COLORS[source],
            fill_opacity=0.9,
            tooltip=f"{name} · celda {label}: {detections:,} focos en {days} días",
        ).add_to(layer)
    layer.add_to(base)


def legend_html() -> str:
    """Escala de colores del fuego y referencias de las fuentes que no son incendios."""
    scale = ", ".join(FIRE_GRADIENT.values())
    dots = "".join(
        f"<span style='display:inline-block;width:10px;height:10px;border-radius:5px;"
        f"background:{color};margin:0 4px 0 10px'></span>{NON_FIRE_LABELS[name]}"
        for name, color in NON_FIRE_COLORS.items()
    )
    return f"""
      <div style="height:8px;border-radius:4px;background:linear-gradient(to right, {scale})"></div>
      <div style="display:flex;justify-content:space-between;color:#495057">
        <span>menos focos de incendio</span><span>más</span></div>
      <div style="color:#495057;margin:6px 0 8px">No es incendio:{dots}</div>
    """
