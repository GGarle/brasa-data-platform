"""Cuenta filas por sensor y día en la tabla raw: comprueba la carga y la idempotencia."""

import os

from brasa_data_platform.redshift import RAW_TABLE, get_connection, qualified

conn = get_connection()
cursor = conn.cursor()
cursor.execute(
    f"""
    select sensor, _requested_date, _source_product, count(*) as filas
    from {qualified(os.environ["REDSHIFT_SCHEMA"], RAW_TABLE)}
    group by 1, 2, 3
    order by 2, 1
    """
)
for sensor, day, product, rows in cursor.fetchall():
    print(f"{day}  {sensor}  {product:<18} {rows:>6} filas")
conn.close()
