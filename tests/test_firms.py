from datetime import date
from pathlib import Path

import polars as pl
import pytest

from brasa_data_platform.firms import (
    FIRMS_SCHEMA,
    add_metadata,
    choose_product,
    parquet_path,
    parse_firms_csv,
)

AVAILABILITY = {
    "VIIRS_NOAA20_SP": ["2018-04-01", "2026-08-31"],
    "VIIRS_NOAA20_NRT": ["2026-09-01", "2026-12-03"],
}

HEADER_NRT = (
    "latitude,longitude,bright_ti4,scan,track,acq_date,acq_time,satellite,"
    "instrument,confidence,version,bright_ti5,frp,daynight"
)


def test_elige_sp_si_cubre_el_dia():
    assert choose_product("NOAA20", date(2025, 9, 10), AVAILABILITY) == "VIIRS_NOAA20_SP"


def test_elige_nrt_si_el_sp_todavia_no_llega():
    assert choose_product("NOAA20", date(2026, 11, 1), AVAILABILITY) == "VIIRS_NOAA20_NRT"


def test_falla_si_ningun_producto_cubre_el_dia():
    with pytest.raises(ValueError):
        choose_product("NOAA20", date(2027, 1, 1), AVAILABILITY)


def test_dia_vacio_mantiene_el_esquema():
    df = parse_firms_csv(HEADER_NRT + "\n")
    assert df.height == 0
    assert dict(df.schema) == FIRMS_SCHEMA


def test_nrt_sin_type_queda_con_type_vacio():
    row = "-4.5,-37.7,312.4,0.6,0.53,2026-12-01,321,N20,VIIRS,n,2.0NRT,291.9,2.05,N"
    df = parse_firms_csv(f"{HEADER_NRT}\n{row}\n")
    assert df["type"][0] is None
    assert df["acq_time"][0] == "321"


def test_metadata_marca_producto_y_dia():
    df = add_metadata(pl.DataFrame({"x": [1]}), "VIIRS_NOAA20_SP", date(2025, 9, 10))
    assert df["_source_product"][0] == "VIIRS_NOAA20_SP"
    assert df["_requested_date"][0] == date(2025, 9, 10)


def test_ruta_particionada_por_sensor_y_dia():
    path = parquet_path(Path("/data"), "NOAA20", date(2025, 9, 10))
    assert path == Path("/data/firms/sensor=NOAA20/acq_date=2025-09-10/data.parquet")
