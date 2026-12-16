# Brasa

Pipeline de datos sobre focos de calor en Sudamérica. Toma las detecciones satelitales de **NASA FIRMS** y los eventos naturales de **NASA EONET**, y los lleva a un modelo dimensional en Redshift. Todo el flujo está orquestado con Airflow y modelado con dbt.

![Flujo del pipeline](docs/brasa-flujo.png)

## Preguntas que responde

- ¿Dónde se concentran los focos de calor cada mes y cómo cambia ese ranking?
- ¿Qué focos son incendios de vegetación y cuáles son volcanes, fuentes fijas (industria, quemadores de gas) o detecciones sobre agua?
- ¿Cuántas detecciones satelitales tiene cada incendio que NASA registra como evento?
- ¿Cómo evoluciona un evento a lo largo del tiempo? Esto se guarda como historial SCD2.

## Arquitectura

| Capa | Herramienta | Qué hace |
|---|---|---|
| Fuentes | FIRMS API, EONET API v3 | FIRMS: detecciones VIIRS de NOAA-20 y NOAA-21. EONET: eventos naturales con geometría. |
| Orquestación | Airflow 3.4 (LocalExecutor, Docker Compose) | Tres DAGs que se disparan entre sí, con reintentos, logs y validaciones intermedias. |
| Data lake | Parquet particionado por día | Copia cruda de cada extracción, para poder recargar sin volver a llamar a la API. |
| Warehouse | Redshift | Tablas `raw_*` cargadas por los DAGs. |
| Transformación | dbt-core + dbt-redshift | staging → snapshot → estrella → marts, con tests. |
| Visualización | folium, Leaflet | Mapas de calor y una app HTML con vistas directiva, analítica y operativa. |

### DAGs

| DAG | Schedule | Tareas |
|---|---|---|
| `firms_daily` | Todos los días a las 06:00 UTC | Consulta qué productos están disponibles, extrae cada sensor en paralelo (dynamic task mapping), valida el Parquet, carga en Redshift, compara las filas cargadas contra las esperadas y dispara `dbt_transform`. |
| `eonet_daily` | Todos los días a las 06:00 UTC | Extrae los eventos del día, filtra los que caen dentro de la región, valida, carga, compara filas y dispara `dbt_transform`. |
| `dbt_transform` | Sin schedule (lo disparan los DAGs anteriores) | `build_staging` → `build_snapshots` → `build_marts`. Cada paso corre `dbt build`, así que los modelos y sus tests se ejecutan juntos. |

En los backfills no se dispara dbt en cada día: una tarea `short_circuit` lo saltea cuando `run_type` es `backfill`. Al terminar la recarga, dbt se corre una sola vez a mano.

## Modelo de datos

![Del dato crudo a las preguntas](docs/brasa-modelo.png)

**Staging** (`stg_*`, vistas): limpieza, tipos, claves y deduplicación.

- `stg_firms_detections`
- `stg_eonet_events`

**Snapshot** (SCD2): `snp_eonet_events` usa la estrategia `check` sobre la fecha de cierre, la última geometría y la magnitud. Si NASA actualiza un evento, se cierra la versión anterior (`dbt_valid_to`) y se abre una nueva.

**Estrella** (`marts/core`):

| Modelo | Tipo | Grano |
|---|---|---|
| `fct_fire_detections` | Hechos | Una detección satelital |
| `dim_date` | Dimensión | Un día; incluye estación del año y temporada de quemas (julio a octubre) |
| `dim_satellite` | Dimensión | Un sensor (NOAA-20, NOAA-21) |
| `dim_heat_source` | Dimensión | Tipo de fuente: vegetación, volcán, fuente fija, sobre agua, sin clasificar |
| `dim_grid_cell` | Dimensión | Celda de 1° × 1°, calculada con la macro `grid_cell_id` |
| `dim_event` | Dimensión | Versión vigente de cada evento EONET, tomada del snapshot |

**Marts** (tablas agregadas, una por pregunta):

| Modelo | Responde |
|---|---|
| `mart_detections_daily` | Detecciones y FRP por día y sensor |
| `mart_hotspots_monthly` | Ranking mensual de celdas con más focos de incendio |
| `mart_heat_sources` | Focos persistentes que no son incendios (volcanes, fuentes fijas, sobre agua) |
| `mart_events_with_hotspots` | Cruce de cada incendio EONET con las detecciones FIRMS de su celda y día |

Las columnas de los modelos de la estrella y de los marts están documentadas en los `.yml` y se publican en Redshift con `persist_docs`.

## Calidad de datos

- **En Airflow:** cada carga valida el Parquet (esquema y filas) antes de escribir en Redshift, y después hace un `count(*)` contra lo esperado. Si no coincide, la corrida falla.
- **En dbt:** tests genéricos (`unique`, `not_null`, `accepted_values`, `relationships` entre la tabla de hechos y cada dimensión) y tests singulares.
- **En el repo:** ruff y pytest corren en GitHub Actions en cada PR.

## Decisiones de diseño

- **SP o NRT por sensor y día.** FIRMS publica dos productos: SP (*standard processing*, definitivo) y NRT (*near real-time*). Para cada sensor y día se usa SP si está disponible y NRT si no. NRT no trae el tipo de fuente, así que esas detecciones quedan como "sin clasificar".
- **Cargas idempotentes.** Cada carga borra el día y lo vuelve a insertar (`DELETE` + `INSERT`). Reprocesar un día no duplica filas.
- **dbt en un venv aparte dentro de la misma imagen** (`/opt/dbt-venv`). Así sus dependencias no chocan con las de Airflow y no hace falta otro contenedor.
- **Un solo schema.** El cluster de Redshift es compartido y el usuario de Redshift asignado no puede crear schemas. Por eso las capas se distinguen por prefijo: `raw_`, `stg_`, `snp_`, `dim_`, `fct_`, `mart_`.
- **Filtro de región propio para EONET.** El filtro por bbox de la API no es estricto: devuelve, por ejemplo, icebergs y tormentas tropicales fuera de la región. Por eso cada geometría se vuelve a filtrar contra la bbox de FIRMS. Los polígonos se reducen a su centroide.
- **`create_table` de a una.** La tarea tiene `max_active_tis_per_dag=1`, porque dos `CREATE TABLE` simultáneos chocan en el catálogo de Redshift durante un backfill.

## Limitaciones conocidas

- La celda de 1° es una aproximación: si dos eventos EONET comparten celda y día, en `mart_events_with_hotspots` reciben las mismas detecciones.
- Los días cargados con NRT no permiten separar incendios de otras fuentes de calor.
- EONET registra solo una parte de los incendios. Los focos sin evento asociado no significan que no haya fuego.

## Cómo correrlo

Requisitos: Docker, `make`, [uv](https://docs.astral.sh/uv/), una MAP_KEY de FIRMS y acceso a un cluster de Redshift.

- La MAP_KEY se pide gratis con un mail en [firms.modaps.eosdis.nasa.gov/api/map_key](https://firms.modaps.eosdis.nasa.gov/api/map_key/).
- La FERNET_KEY se genera con:
  ```bash
  python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
  ```

```bash
cp .env.example .env        # completar la MAP_KEY de FIRMS y las credenciales de Redshift
make install                # entorno local para tests, mapas y la app
make build                  # imagen de Airflow con el venv de dbt
make init                   # base de Airflow, una sola vez
make up                     # Airflow queda en http://localhost:8080
```

El `.env` está en `.gitignore` y nunca se versiona. Los mensajes de error no incluyen la URL de FIRMS, porque esa URL lleva la MAP_KEY.

| Comando | Qué hace |
|---|---|
| `make up` / `make down` | Levanta o baja Airflow |
| `make check` | ruff + pytest |
| `make dags` | Lista los errores de importación de los DAGs |
| `make backfill FROM=AAAA-MM-DD TO=AAAA-MM-DD` | Recarga un rango de días de FIRMS |
| `make counts` | Filas cargadas por día, sensor y producto |
| `make map MONTH=AAAA-MM` | Mapa de calor del mes, con el ranking de celdas → `data/maps/` |
| `make timeline FROM=AAAA-MM-DD TO=AAAA-MM-DD` | Animación día a día → `data/maps/` |
| `make app FROM=AAAA-MM-DD TO=AAAA-MM-DD` | App con las tres vistas → `data/app/` |

## Mapas y app

**Demo en línea:** [ggarle.github.io/brasa-data-platform/app.html](https://ggarle.github.io/brasa-data-platform/app.html) (agosto a noviembre de 2026, se abre sin instalar nada).

`make map` genera un mapa de calor de los focos de incendio del mes. Las celdas con más detecciones aparecen numeradas y además se muestran en una tabla. `make timeline` anima el mismo dato día por día, con controles de reproducción. En los dos mapas hay una capa aparte para las fuentes que no son incendios (volcanes, fuentes fijas, detecciones sobre agua), así no se confunden con fuego.

`make app` arma un solo HTML con los datos adentro, que se abre sin servidor y sin conexión a Redshift. Tiene tres vistas sobre el mismo mapa:

| Vista | Para quién | Qué muestra |
|---|---|---|
| Directiva | Quien decide y necesita el resumen | Focos del mes, comparación con el mismo mes del año anterior, las 5 zonas más afectadas y una frase que lo resume |
| Analítica | Quien estudia el fenómeno | La temporada día por día con reproducir y pausar, la comparación con los mismos días del año anterior y el ranking del mes |
| Operativa | Quien tiene que salir a combatir | Zonas con fuego en las últimas 72 horas, ordenadas por intensidad, marcadas como nuevas, en crecimiento, estables o en baja, con la coordenada del punto más activo |

Las capas de calor que no es incendio y de eventos EONET se prenden desde el control del mapa, en cualquier vista. Las comparaciones entre años usan todas las detecciones, porque el producto NRT no clasifica el tipo de fuente.

La vista operativa es una demostración sobre datos históricos. En operación se alimentaría con el producto NRT de FIRMS, que se publica unas 3 horas después del paso del satélite.

## Validación contra fuentes externas

En septiembre de 2026 el INPE informó que los focos en el estado de Amazonas casi se cuadruplicaron respecto de septiembre de 2025, con Novo Aripuanã y Apuí a la cabeza del área quemada y una concentración inusual de fuego alrededor de Manaus. La consulta `docs/validacion_amazonas.sql` compara los mismos meses en el modelo:

| Zona | Sep 2025 | Sep 2026 | Cambio |
|---|---|---|---|
| Amazonas (rectángulo aproximado) | 21.397 | 58.727 | ×2,7 |
| Alrededores de Manaus (celdas -4, -60 y -4, -59) | 1.183 | 8.597 | ×7,3 |
| Apuí / Novo Aripuanã (celda -7, -60) | 159 | 5.473 | ×34 |

Los números absolutos no se comparan con los del INPE, que cuenta con un único satélite de referencia y solo dentro de Brasil. Lo que coincide es dónde se quemó y cuánto cambió.

## Estructura

```
dags/            firms_daily, eonet_daily, dbt_transform
src/brasa_data_platform/
                 firms.py, eonet.py, redshift.py, transform.py
dbt/
  models/staging/
  models/marts/core/    estrella
  models/marts/         marts
  snapshots/            SCD2 de eventos EONET
  macros/               grid_cell_id
scripts/         mapas (folium) y app (build_app.py + app_template.html)
tests/           pytest
docs/            diagramas y consulta de validación
```
