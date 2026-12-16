# atajos para no recordar comandos largos; los mismos chequeos que corre el CI
.PHONY: help install lint format test check requirements build init up down counts backfill

FROM ?= 2025-09-10
TO ?= 2025-09-13

help:
	@echo "make install       instala dependencias locales (uv)"
	@echo "make check         lint + formato + tests, igual que el CI"
	@echo "make format        formatea el codigo con ruff"
	@echo "make requirements  regenera requirements.txt desde uv.lock"
	@echo "make build         regenera requirements y construye la imagen de Airflow"
	@echo "make init          inicializa la base de Airflow (una sola vez)"
	@echo "make up / down     levanta o baja Airflow"
	@echo "make backfill FROM=2025-01-01 TO=2025-01-31   backfill de ese rango"
	@echo "make counts        filas por sensor y dia en Redshift"

install:
	uv sync

lint:
	uv run ruff check .

format:
	uv run ruff format .

test:
	uv run pytest

check: lint test
	uv run ruff format --check .

requirements:
	uv export --no-dev --no-hashes --no-emit-project -o requirements.txt

build: requirements
	docker compose build

init:
	docker compose up airflow-init

up:
	docker compose up -d

down:
	docker compose down

counts:
	uv run --env-file .env scripts/check_raw_counts.py

# reprocesa todo el rango (completed): como el pipeline es idempotente, no duplica
backfill:
	docker compose exec airflow-scheduler airflow backfill create --dag-id firms_daily --from-date $(FROM) --to-date $(TO) --reprocess-behavior completed

dags: ## muestra los errores de importación de los DAGs en Airflow (tiene que decir "No data found")
	docker compose exec airflow-scheduler airflow dags list-import-errors

map: ## abre el mapa de las zonas con más focos de un mes (MONTH=2025-09 por defecto)
	uv run --env-file .env scripts/map_hotspots.py $(or $(MONTH),2025-09)

timeline: ## animación día por día de los focos (FROM=2025-08-01 TO=2025-10-31 por defecto)
	uv run --env-file .env scripts/map_timeline.py $(or $(FROM),2025-08-01) $(or $(TO),2025-10-31)

app:
	uv run --env-file .env scripts/build_app.py $(FROM) $(TO)
