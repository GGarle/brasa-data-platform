# Brasa

Pipeline de datos que trae todos los días las detecciones satelitales de focos de calor en Sudamérica (NASA FIRMS), las guarda en Parquet y las carga en Amazon Redshift, orquestado con Airflow.

> Estado: extracción, staging en Parquet y carga a Redshift funcionando, con backfill e idempotencia probados. En desarrollo: modelado con dbt (staging, esquema estrella y marts).

## Qué hace

Cada día el pipeline:

1. Consulta qué fechas tiene publicadas NASA para cada producto satelital.
2. Elige el producto definitivo (SP) si cubre el día, o el rápido (NRT) si todavía no.
3. Trae las detecciones de dos sensores VIIRS (NOAA-20 y NOAA-21) en paralelo.
4. Las guarda en Parquet, un archivo por sensor y día.
5. Las carga en Redshift, reemplazando ese sensor y ese día.

El histórico se carga con el backfill nativo de Airflow, usando el mismo DAG.

## Arquitectura

```mermaid
flowchart LR
    A[NASA FIRMS API] --> B[Extracción<br/>Python + Polars]
    B --> C[(Parquet local<br/>bronze)]
    C --> D[(Redshift<br/>raw_firms_detections)]
    D -.-> E[dbt staging<br/>silver]
    E -.-> F[dbt marts<br/>gold]
```

Orquestación: Airflow 3 (LocalExecutor) sobre Docker Compose. Las líneas punteadas están en desarrollo.

Es un ELT centrado en el warehouse, con capas medallion: primero se carga el dato crudo y después se transforma dentro de Redshift.

## Stack

| Pieza | Herramienta | Por qué |
|---|---|---|
| Orquestación | Airflow 3.4 | DAG diario con reintentos y backfill desde la interfaz |
| Executor | LocalExecutor | Un solo nodo y carga diaria liviana; Celery + Redis no se justifica |
| Extracción | Python + requests + Polars | Polars: menos memoria, usa todos los núcleos y escala al histórico sin cambiar de herramienta |
| Staging | Parquet en volumen local | Columnar y comprimido (~20 bytes por detección) |
| Warehouse | Amazon Redshift | Destino del modelo y de las consultas |
| Modelado | dbt (en desarrollo) | Transformaciones en SQL con tests |
| Dependencias | uv | Lockfile reproducible; `requirements.txt` se exporta para la imagen de Airflow |
| Calidad de código | ruff + pytest + GitHub Actions | Lint, formato y tests en cada Pull Request |

## Datos

**Fuente:** [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/api/area/), detecciones VIIRS de NOAA-20 y NOAA-21 sobre un rectángulo que cubre Sudamérica (`-82,-56,-34,13`).

**Productos:** SP (procesamiento estándar, definitivo, publicado meses después) y NRT (casi tiempo real, disponible en horas). El pipeline consulta `data_availability` en cada corrida y elige solo.

**Volumen medido:** entre ~7.000 (diciembre) y ~14.500 (septiembre) detecciones por día y por sensor. En Parquet son unos 120 MB por año con los dos sensores.

**Precauciones al analizar:**

- Una detección es un píxel anómalamente caliente, no un incendio confirmado: el número de detecciones no es el número de incendios ni la superficie quemada.
- El satélite no ve a través de las nubes: cero detecciones no siempre significa cero fuego.
- La columna `type` (solo en SP) distingue vegetación, volcanes y fuentes estáticas como industrias; no distingue fuego natural de provocado.
- No se mezclan sensores a lo largo del tiempo: más satélites mirando generan más detecciones aunque no haya más fuego.

**Atribución:** We acknowledge the use of data and/or imagery from NASA's Fire Information for Resource Management System (FIRMS) (https://www.earthdata.nasa.gov/firms), part of NASA's Earth Science Data and Information System (ESDIS).

## Cómo correrlo

**Requisitos:** Docker Desktop (con al menos 4 GB de memoria asignados), una `MAP_KEY` gratuita de FIRMS ([pedirla acá](https://firms.modaps.eosdis.nasa.gov/api/map_key/)) y acceso a un Redshift. Para desarrollo local, además, [uv](https://docs.astral.sh/uv/).

**1. Configuración.** Copiar `.env.example` como `.env` y completar:

| Variable | Qué es |
|---|---|
| `FIRMS_MAP_KEY` | Clave de la API de FIRMS |
| `AIRFLOW_UID` | Usuario de los contenedores (`50000` en Windows y Mac) |
| `FERNET_KEY` | Clave para encriptar conexiones y variables de Airflow |
| `REDSHIFT_HOST`, `REDSHIFT_PORT`, `REDSHIFT_DB` | Conexión a Redshift |
| `REDSHIFT_USER`, `REDSHIFT_PASSWORD` | Credenciales |
| `REDSHIFT_SCHEMA` | Schema donde se crean las tablas |

Para generar una `FERNET_KEY`:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

**2. Levantar Airflow:**

```bash
docker compose build
docker compose up airflow-init
docker compose up -d
```

Interfaz en http://localhost:8080 (usuario `airflow`, contraseña `airflow`).

**3. Correr el pipeline.** Activar el DAG `firms_daily`. Corre solo todos los días a las 06:00 UTC. Para el histórico: **Trigger → Backfill**, elegir el rango de fechas.

**4. Verificar la carga:**

```bash
uv run --env-file .env scripts/check_raw_counts.py
```

Muestra las filas por sensor y día en Redshift.

**Tests y lint**, igual que en CI:

```bash
uv run ruff check .
uv run ruff format --check .
uv run pytest
```

## Estructura del repositorio

```text
dags/
  firms_daily.py        DAG diario: disponibilidad → extracción → carga
  smoke_test.py         DAG de prueba del entorno
src/brasa_data_platform/
  firms.py              extracción: disponibilidad, elección SP/NRT, descarga, Parquet
  redshift.py           carga: conexión, tabla raw, carga idempotente
  transform.py          transformaciones con Polars
tests/                  tests unitarios (sin red ni Redshift)
scripts/                exploración de la API y verificaciones
docker-compose.yaml     Airflow 3 con LocalExecutor
Dockerfile              imagen de Airflow con las dependencias del proyecto
```

## Decisiones de diseño

**Un día por corrida, según el intervalo de datos.** El DAG usa `CronDataIntervalTimetable("0 6 * * *")`: cada corrida procesa el día en que empieza su intervalo y se ejecuta al cerrarlo, cuando NASA ya publicó ese día. El día sale de `data_interval_start`, nunca de la fecha actual, así funciona igual en corridas diarias y en backfill. (En Airflow 3, un horario cron común no genera intervalos de datos; por eso este timetable).

**SP o NRT, decidido en cada corrida.** No hay una fecha de corte fija: el pipeline consulta la disponibilidad publicada por NASA. Cuando NASA publica el SP de un período, el pipeline lo toma solo.

**Idempotencia en las dos capas.**

- Parquet: la ruta depende solo del sensor y el día (`sensor=NOAA20/acq_date=2025-09-10/data.parquet`). Reprocesar pisa el archivo. Si un día se cargó como NRT y se reprocesa con el SP disponible, el SP lo reemplaza.
- Redshift: en una transacción se borra el sensor y el día y se vuelven a insertar. Si algo falla, rollback.

Probado: dos backfills completos sobre los mismos días dejan los mismos conteos.

**Esquema fijo en la extracción.** Un día sin detecciones o un día NRT (que no trae `type`) generan un Parquet con las mismas columnas y tipos que el resto.

**Capas con prefijos.** El usuario de Redshift no puede crear schemas, así que las capas se separan dentro del schema asignado: `raw_`, `stg_`, y `dim_` / `fct_` / `mart_`.

**Carga en lotes.** Inserts de 1.000 filas por consulta para reducir los viajes al servidor. La tabla raw tiene `sortkey (_requested_date)` para que los borrados y filtros por día no recorran toda la tabla.

**Seguridad.** Las credenciales viven solo en `.env` (fuera del repo). Los errores HTTP se arman sin la URL, porque la URL de FIRMS contiene la `MAP_KEY`.

**Staging local en vez de S3.** El staging en Parquet vive en un volumen local montado en los contenedores. No se usa S3 porque el acceso no está garantizado en el entorno disponible; la carga a Redshift se hace desde Python.

## Limitaciones y trabajo futuro

- Modelado con dbt: staging, esquema estrella y marts (en desarrollo).
- Asignación de país a cada detección mediante cruce espacial con límites administrativos.
- Segunda fuente: NASA EONET (eventos naturales catalogados), con historial de cambios (SCD2).
- Histórico mundial y procesamiento distribuido (Spark + Iceberg) como evolución hacia un lakehouse.
- En producción, Airflow correría en un servicio administrado (por ejemplo Amazon MWAA) en vez de Docker local.

## Video

Link al video de defensa: _pendiente_.
