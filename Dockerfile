FROM apache/airflow:2.10.4

# 1. Cambiamos al usuario root para poder instalar paquetes del sistema operativo (Linux)
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgomp1 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# 2. Volvemos al usuario de Airflow por seguridad (Buenas prácticas)
USER airflow

# 3. Instalamos tus librerías de Python (Tu código actual)
COPY requirements.txt /
RUN pip install --no-cache-dir -r /requirements.txt