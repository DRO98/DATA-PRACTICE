FROM python:3.10-slim-bookworm

WORKDIR /app

# Herramientas esenciales
RUN apt-get update && apt-get install -y gcc default-libmysqlclient-dev pkg-config procps curl && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN pip install --no-cache-dir Flask-SocketIO eventlet futurist cassandra-driver kafka-python pymongo iso8601

# Copiamos TODO el contenido de resources/web directamente en /app
COPY resources/web/ /app/

# Nos aseguramos de estar en /app donde están los scripts
WORKDIR /app

EXPOSE 5001

# Ejecutamos el script que ahora está en la raíz del WORKDIR
CMD ["python", "predict_flask.py"]