#!/bin/bash
# ============================================================
# run_lakehouse.sh  — Puntos 1 y 4
# UBICACIÓN: practica_creativa/run_lakehouse.sh  (raíz del repo)
#
# Uso:
#   bash run_lakehouse.sh setup   → Carga CSV → Iceberg en MinIO  (Punto 1)
#   bash run_lakehouse.sh train   → Entrena RF desde Iceberg       (Punto 4)
#   bash run_lakehouse.sh all     → setup + train
#
# FIX: usa iceberg-spark-runtime-4.0_2.13:1.10.1, el único JAR oficial
#      compatible con Spark 4.x (el 3.5 da NoSuchMethodError en Spark 4)
# ============================================================

set -e

PROJECT_HOME="${PROJECT_HOME:-/home/alejandro.cuevas/practica_creativa}"
MINIO_ENDPOINT="http://localhost:9000"

# ── Paquetes Maven ────────────────────────────────────────────────────────────
# CRÍTICO: iceberg-spark-runtime-4.0_2.13 (no 3.5) para Spark 4.1.1
# hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262 para S3A → MinIO
ICEBERG_PKG="org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1"
HADOOP_PKG="org.apache.hadoop:hadoop-aws:3.3.4"
AWS_PKG="com.amazonaws:aws-java-sdk-bundle:1.12.262"
PACKAGES="${ICEBERG_PKG},${HADOOP_PKG},${AWS_PKG}"

# ── Configuración Spark para Iceberg + MinIO ──────────────────────────────────
SPARK_CONF=(
    "--conf" "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "--conf" "spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog"
    "--conf" "spark.sql.catalog.lakehouse.type=hadoop"
    "--conf" "spark.sql.catalog.lakehouse.warehouse=s3a://lakehouse/"
    "--conf" "spark.hadoop.fs.s3a.endpoint=${MINIO_ENDPOINT}"
    "--conf" "spark.hadoop.fs.s3a.access.key=minioadmin"
    "--conf" "spark.hadoop.fs.s3a.secret.key=minioadmin123"
    "--conf" "spark.hadoop.fs.s3a.path.style.access=true"
    "--conf" "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem"
    "--conf" "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    "--conf" "spark.driver.memory=4g"
    "--conf" "spark.executor.memory=4g"
)

# ── Helpers ───────────────────────────────────────────────────────────────────
check_minio() {
    echo "🔍 Verificando MinIO en ${MINIO_ENDPOINT}..."
    if ! curl -sf "${MINIO_ENDPOINT}/minio/health/live" > /dev/null 2>&1; then
        echo ""
        echo "❌ MinIO no está disponible."
        echo "   Lánzalo primero: bash start_minio.sh"
        exit 1
    fi
    echo "   ✅ MinIO OK"
}

run_setup() {
    echo ""
    echo "══════════════════════════════════════════════════════════"
    echo "  Punto 1 — Cargando CSV de vuelos → Iceberg en MinIO"
    echo "══════════════════════════════════════════════════════════"
    cd "${PROJECT_HOME}"
    source env/bin/activate
    export PROJECT_HOME

    spark-submit \
        --master "local[*]" \
        --packages "${PACKAGES}" \
        "${SPARK_CONF[@]}" \
        resources/setup_lakehouse.py

    echo ""
    echo "✅ Punto 1 completado — datos en s3a://lakehouse/flights/data/"
}

run_train() {
    echo ""
    echo "══════════════════════════════════════════════════════════"
    echo "  Punto 4 — Entrenando modelo desde Iceberg → MinIO"
    echo "══════════════════════════════════════════════════════════"
    cd "${PROJECT_HOME}"
    source env/bin/activate
    export PROJECT_HOME

    spark-submit \
        --master "local[*]" \
        --packages "${PACKAGES}" \
        "${SPARK_CONF[@]}" \
        resources/train_spark_mllib_model.py

    echo ""
    echo "✅ Punto 4 completado — modelo en s3a://lakehouse/models/ y models/ local"
}

# ── Main ──────────────────────────────────────────────────────────────────────
CMD="${1:-help}"
case "$CMD" in
    setup) check_minio; run_setup ;;
    train) check_minio; run_train ;;
    all)   check_minio; run_setup; run_train ;;
    *)
        echo ""
        echo "Uso: bash run_lakehouse.sh [setup|train|all]"
        echo ""
        echo "  setup  → Carga CSV de vuelos a tabla Iceberg en MinIO    (Punto 1)"
        echo "  train  → Entrena modelo leyendo de Iceberg, guarda en MinIO (Punto 4)"
        echo "  all    → setup + train"
        echo ""
        echo "Prerequisito: bash start_minio.sh"
        exit 1
        ;;
esac