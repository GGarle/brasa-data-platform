"""Prueba la conexión a Redshift y muestra qué permisos tiene el usuario."""

import os

import redshift_connector

conn = redshift_connector.connect(
    host=os.environ["REDSHIFT_HOST"],
    port=int(os.environ["REDSHIFT_PORT"]),
    database=os.environ["REDSHIFT_DB"],
    user=os.environ["REDSHIFT_USER"],
    password=os.environ["REDSHIFT_PASSWORD"],
)
cursor = conn.cursor()

# quién soy y dónde estoy conectado
cursor.execute("select current_user, current_database()")
print("Usuario y base:", cursor.fetchone())

# en qué schemas este usuario puede crear tablas
cursor.execute(
    "select nspname from pg_namespace where has_schema_privilege(nspname, 'create') order by 1"
)
print("Schemas con permiso de creación:", [row[0] for row in cursor.fetchall()])

# si puede crear schemas nuevos en la base (para separar raw / staging / marts)
cursor.execute("select has_database_privilege(current_database(), 'create')")
print("¿Puede crear schemas nuevos?:", cursor.fetchone()[0])

conn.close()
