from datetime import date

import polars as pl
import pytest

from brasa_data_platform.redshift import BATCH_SIZE, build_insert, load_day, qualified


class FakeCursor:
    """Cursor de mentira: anota las consultas en vez de mandarlas a Redshift."""

    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, params=None):
        if self.conn.fail_on_insert and sql.startswith("insert"):
            raise RuntimeError("se cortó la conexión")
        self.conn.queries.append(sql)


class FakeConnection:
    def __init__(self, fail_on_insert=False):
        self.queries = []
        self.committed = False
        self.rolled_back = False
        self.fail_on_insert = fail_on_insert

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True


def test_nombre_con_schema_entre_comillas():
    assert qualified("2026_x_schema", "t") == '"2026_x_schema"."t"'


def test_insert_de_varias_filas():
    sql = build_insert("t", ["a", "b"], 2)
    assert sql == "insert into t (a, b) values (%s, %s), (%s, %s)"


def test_carga_borra_el_dia_antes_de_insertar():
    conn = FakeConnection()
    df = pl.DataFrame({"latitude": [1.0, 2.0]})
    assert load_day(conn, "s", df, "NOAA20", date(2025, 9, 10)) == 2
    assert conn.queries[0].startswith("delete")
    assert conn.queries[1].startswith("insert")
    assert conn.committed


def test_carga_en_lotes():
    conn = FakeConnection()
    df = pl.DataFrame({"latitude": [0.0] * (BATCH_SIZE + 1)})
    load_day(conn, "s", df, "NOAA20", date(2025, 9, 10))
    assert len([q for q in conn.queries if q.startswith("insert")]) == 2


def test_si_falla_no_confirma_nada():
    conn = FakeConnection(fail_on_insert=True)
    df = pl.DataFrame({"latitude": [1.0]})
    with pytest.raises(RuntimeError):
        load_day(conn, "s", df, "NOAA20", date(2025, 9, 10))
    assert conn.rolled_back
    assert not conn.committed
