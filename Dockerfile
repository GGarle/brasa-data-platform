# imagen oficial de Airflow con la misma versión de Python que el proyecto (.python-version)
FROM apache/airflow:3.4.0-python3.12

# requirements.txt se genera desde uv.lock, no se edita a mano
COPY requirements.txt /requirements.txt

# apache-airflow queda fijado a la versión de la imagen para que pip no lo cambie al resolver
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
