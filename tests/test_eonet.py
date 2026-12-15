"""Tests de la extracción de EONET, con eventos armados a mano: no llaman a la API."""

from datetime import date

from brasa_data_platform.eonet import (
    EONET_SCHEMA,
    add_metadata,
    centroid,
    flatten_events,
    in_bbox,
    to_eonet_bbox,
)

DAY = date(2026, 11, 27)
BBOX = "-82,-56,-34,13"  # Sudamérica, en el orden de FIRMS
SQUARE = [[[-58, -25], [-56, -25], [-56, -23], [-58, -23], [-58, -25]]]

EVENTS = [
    {
        "id": "EONET_1",
        "title": "Wildfire in Guyana",
        "closed": "2026-12-04T00:00:00Z",
        "categories": [{"id": "wildfires", "title": "Wildfires"}],
        "sources": [{"id": "GDACS"}],
        "geometry": [
            {"date": "2026-11-26T19:00:00Z", "type": "Point", "coordinates": [-58.0, 6.0]},
            {
                "date": "2026-11-27T19:00:00Z",
                "type": "Point",
                "coordinates": [-58.5, 6.5],
                "magnitudeValue": 5277,
                "magnitudeUnit": "ha",
            },
        ],
    },
    {
        "id": "EONET_2",
        "title": "Flood in Paraguay",
        "closed": None,
        "categories": [{"id": "floods", "title": "Floods"}],
        "sources": [{"id": "GDACS"}, {"id": "ReliefWeb"}],
        "geometry": [{"date": "2026-11-27T20:00:00Z", "type": "Polygon", "coordinates": SQUARE}],
    },
    {
        "id": "EONET_3",
        "title": "Iceberg D33B",
        "closed": None,
        "categories": [{"id": "seaLakeIce", "title": "Sea and Lake Ice"}],
        "sources": [{"id": "NATICE"}],
        "geometry": [
            {"date": "2026-11-27T00:00:00Z", "type": "Point", "coordinates": [-44.4, -73.1]}
        ],
    },
]


def test_bbox_changes_order():
    assert to_eonet_bbox("-82,-56,-34,13") == "-82,13,-34,-56"


def test_centroid_of_point():
    assert centroid({"type": "Point", "coordinates": [-58.5, 6.5]}) == (6.5, -58.5)


def test_centroid_of_polygon_ignores_closing_vertex():
    assert centroid({"type": "Polygon", "coordinates": SQUARE}) == (-24.0, -57.0)


def test_in_bbox():
    assert in_bbox(-11.7, -46.6, BBOX)
    assert not in_bbox(-73.1, -44.4, BBOX)  # iceberg antártico
    assert not in_bbox(27.6, -63.6, BBOX)  # tormenta en el Caribe


def test_flatten_drops_geometries_outside_the_region():
    df = flatten_events(EVENTS, DAY, BBOX)
    assert "EONET_3" not in df["event_id"].to_list()


def test_flatten_keeps_only_geometries_of_the_day():
    df = flatten_events(EVENTS, DAY, BBOX)
    assert df.height == 2
    assert all(value.startswith("2026-11-27") for value in df["geometry_date"])


def test_flatten_joins_sources_and_keeps_magnitude():
    df = flatten_events(EVENTS, DAY, BBOX).sort("event_id")
    assert df["sources"].to_list() == ["GDACS", "GDACS,ReliefWeb"]
    assert df["magnitude_value"].to_list() == [5277.0, None]


def test_flatten_without_events_keeps_schema():
    df = flatten_events([], DAY, BBOX)
    assert df.height == 0
    assert dict(df.schema) == EONET_SCHEMA


def test_metadata_on_empty_day():
    df = add_metadata(flatten_events([], DAY, BBOX), DAY)
    assert df.height == 0
    assert "_requested_date" in df.columns and "_ingested_at" in df.columns
