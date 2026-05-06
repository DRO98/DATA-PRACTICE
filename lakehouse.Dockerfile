# Dockerfile para Lakehouse (Punto 1 & 4) — Setup y Training con Spark 4.1.1
# Basado en eclipse-temurin:17-jdk-jammy + Python 3.10 + Spark 4.1.1

FROM eclipse-temurin:17-jdk-jammy

# Instalar Python, pip y utilidades
RUN apt-get update && apt-get install -y \
    python3.10 \
    python3-pip \
    curl \
    wget \
    git \
    && rm -rf /var/lib/apt/lists/*

COPY spark-local.tgz /tmp/
RUN tar -xzf /tmp/spark-local.tgz -C /opt && \
    rm /tmp/spark-local.tgz

ENV SPARK_HOME=/opt/spark-4.1.1-bin-hadoop3
ENV PATH=$SPARK_HOME/bin:$PATH
ENV JAVA_HOME=/opt/java/openjdk

# Copiar el proyecto
COPY . /app/project
WORKDIR /app/project

# Instalar dependencias Python
RUN python3 -m pip install --no-cache-dir \
    pyspark==4.1.1 \
    py4j==0.10.9.9 \
    numpy \
    boto3 \
    mlflow==2.11.3

# Crear directorio de modelos
RUN mkdir -p /app/project/models

RUN chmod +x /app/project/resources/airflow_train_entrypoint.sh

# Default: ejecutar setup_lakehouse.py (puede ser override con 'command')
CMD spark-submit \
  --master local[*] \
  --packages "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262" \
  /app/project/resources/setup_lakehouse.py
