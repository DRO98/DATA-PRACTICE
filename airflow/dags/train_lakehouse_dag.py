"""
DAG de ejemplo: entrena el modelo PySpark leyendo Iceberg en MinIO y registra métricas en MLflow.

Requisitos:
  1. Red Docker externa `practica_bigdata_net` (levanta antes `docker compose up` del stack principal).
  2. Imagen lakehouse construida (misma que lakehouse-train en docker-compose principal), por defecto:
     practica_creativa-lakehouse-train:latest
  3. Servicios minio, kafka, etc. accesibles desde esa red.

Airflow UI: http://localhost:8088  (admin/admin según docker-compose.airflow.yml)
MLflow UI: http://localhost:5002
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

# Debe coincidir con el nombre de imagen que genera `docker compose build lakehouse-train`
LAKEHOUSE_IMAGE = "practica_creativa-lakehouse-train:latest"

default_args = {
    "owner": "practica_creativa",
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="lakehouse_train_mlflow",
    default_args=default_args,
    description="Entrenamiento RF desde Iceberg (MinIO) + MLflow",
    schedule_interval=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["lakehouse", "spark", "mlflow"],
) as dag:
    train = DockerOperator(
        task_id="lakehouse_train_container",
        image=LAKEHOUSE_IMAGE,
        api_version="auto",
        docker_url="unix://var/run/docker.sock",
        network_mode="practica_bigdata_net",
        auto_remove=True,
        mount_tmp_dir=False,
        environment={
            "PROJECT_HOME": "/app/project",
            "MINIO_ENDPOINT": "http://minio:9000",
            "MINIO_ACCESS": "minioadmin",
            "MINIO_SECRET": "minioadmin123",
            "MLFLOW_TRACKING_URI": "http://mlflow:5000",
        },
        command="bash -lc '/app/project/resources/airflow_train_entrypoint.sh'",
    )
