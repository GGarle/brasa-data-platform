from datetime import datetime, timezone

import polars as pl

from brasa_data_platform.transform import add_acq_datetime


def test_acq_time_sin_ceros_se_rellena():
    df = pl.DataFrame({"acq_date": ["2025-09-10"], "acq_time": ["321"]})
    result = add_acq_datetime(df)
    assert result["acq_datetime"][0] == datetime(2025, 9, 10, 3, 21, tzinfo=timezone.utc)


def test_medianoche_y_un_digito():
    df = pl.DataFrame({"acq_date": ["2025-09-10"], "acq_time": ["5"]})
    result = add_acq_datetime(df)
    assert result["acq_datetime"][0] == datetime(2025, 9, 10, 0, 5, tzinfo=timezone.utc)


def test_no_pisa_columnas_originales():
    df = pl.DataFrame({"acq_date": ["2025-09-10"], "acq_time": ["1430"]})
    result = add_acq_datetime(df)
    assert result["acq_time"][0] == "1430"
