#!/usr/bin/env python3
"""
setup_lakehouse.py  — Punto 1
==============================
Carga los datos CSV de vuelos al Data Lakehouse (MinIO + Iceberg).

UBICACIÓN EN EL REPO: practica_creativa/resources/setup_lakehouse.py

FIX: usa iceberg-spark-runtime-4.0_2.13:1.10.1 (compatible con Spark 4.1.1)
     El runtime 3.5 da NoSuchMethodError: SQLContext.conf() en Spark 4.x

Uso (desde la raíz del proyecto):
  bash run_lakehouse.sh setup

  O directamente:
  spark-submit \\
    --master local[*] \\
    --packages org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,\\
org.apache.hadoop:hadoop-aws:3.3.4,\\
com.amazonaws:aws-java-sdk-bundle:1.12.262 \\
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \\
    --conf spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog \\
    --conf spark.sql.catalog.lakehouse.type=hadoop \\
    --conf spark.sql.catalog.lakehouse.warehouse=s3a://lakehouse/ \\
    --conf spark.hadoop.fs.s3a.endpoint=http://localhost:9000 \\
    --conf spark.hadoop.fs.s3a.access.key=minioadmin \\
    --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 \\
    --conf spark.hadoop.fs.s3a.path.style.access=true \\
    --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \\
    resources/setup_lakehouse.py
"""

import os
import sys
from pyspark.sql import SparkSession

# ── Configuración ─────────────────────────────────────────────────────────────
PROJECT_HOME     = os.environ.get("PROJECT_HOME", "/home/alejandro.cuevas/practica_creativa")
DATA_DIR         = os.path.join(PROJECT_HOME, "data")
MINIO_ENDPOINT   = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS     = "minioadmin"
MINIO_SECRET     = "minioadmin123"
LAKEHOUSE_BUCKET = "lakehouse"
FLIGHTS_TABLE    = "lakehouse.flights.data"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("SetupLakehouse_Punto1")
        # ── Iceberg catalog (4.0 runtime para Spark 4.x) ─────────────────
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse",
                "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse",
                f"s3a://{LAKEHOUSE_BUCKET}/")
        # ── S3A → MinIO ───────────────────────────────────────────────────
        .config("spark.hadoop.fs.s3a.endpoint",        MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key",      MINIO_ACCESS)
        .config("spark.hadoop.fs.s3a.secret.key",      MINIO_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        # Corregir properties que en algunos Hadoop vienen con sufijos ("60s", "24h")
        # y provocan NumberFormatException; definir como enteros (segundos/milisegundos)
        .config("spark.hadoop.fs.s3a.threads.keepalivetime", "60")
        .config("spark.hadoop.fs.s3a.connection.establish.timeout", "30000")  # 30s en ms
        .config("spark.hadoop.fs.s3a.connection.timeout", "200000")  # 200s en ms
        .config("spark.hadoop.fs.s3a.connection.ttl", "300000")  # 5m en ms
        .config("spark.hadoop.fs.s3a.assumed.role.session.duration", "1800000")  # 30m en ms
        .config("spark.hadoop.fs.s3a.multipart.purge.age", "86400")  # 24h en segundos
        .config("spark.hadoop.fs.s3a.retry.interval", "500")  # ms
        # ── Rendimiento ───────────────────────────────────────────────────
        # También configurar sin prefijo spark.hadoop para Hadoop directo
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )


def find_data_files(data_dir):
    """Busca todos los JSONL en data/ (incluyendo subdirectorios)."""
    data_files = []
    for root, dirs, files in os.walk(data_dir):
        for f in files:
            if f.endswith(".jsonl") or f.endswith(".jsonl.bz2"):
                data_files.append(os.path.join(root, f))
    return data_files


def main():
    import boto3
    from botocore.client import Config
    s3 = boto3.client('s3',
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
        config=Config(signature_version='s3v4')
    )
    try:
        s3.create_bucket(Bucket='lakehouse')
        print("✅ Bucket 'lakehouse' creado")
    except Exception:
        print("✅ Bucket 'lakehouse' ya existe")

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    print(f"\n✅ SparkSession OK (Spark {spark.version})")
    print(f"   PROJECT_HOME : {PROJECT_HOME}")
    print(f"   DATA_DIR     : {DATA_DIR}")

    # 1. Localizar datos ──────────────────────────────────────────────────────
    data_files = find_data_files(DATA_DIR)
    if not data_files:
        print(f"\n❌ No se encontraron archivos de datos (JSONL) en {DATA_DIR}")
        print("   Descarga los datos primero:")
        print("   bash resources/download_data.sh")
        sys.exit(1)

    print(f"\n📂 Archivos encontrados: {len(data_files)}")
    for f in data_files[:5]:
        print(f"   {f}")
    if len(data_files) > 5:
        print(f"   ... y {len(data_files) - 5} más")

    # 2. Leer JSON ────────────────────────────────────────────────────────────
    print("\n📖 Leyendo datos de vuelos...")
    df_raw = (
        spark.read
        .json(data_files)
    )

    print(f"   Columnas detectadas: {list(df_raw.columns)}")

    # Columnas que usa train_spark_mllib_model.py
    model_cols = [
        "DayOfWeek", "DayofMonth", "Month",
        "UniqueCarrier", "Origin", "Dest",
        "Distance", "DepDelay", "ArrDelay",
        "CRSDepTime", "CRSArrTime",
        "FlightDate", "FlightNum", "Cancelled"
    ]
    existing = [c for c in model_cols if c in df_raw.columns]
    if len(existing) < 4:
        existing = list(df_raw.columns)
        print("   ⚠️  Columnas no reconocidas — guardando dataset completo")
    else:
        print(f"   Columnas seleccionadas ({len(existing)}): {existing}")

    df = df_raw.select(existing)
    total = df.count()
    print(f"   ✅ {total:,} registros leídos")

    # 3. Crear namespace ───────────────────────────────────────────────────────
    print("\n🗄️  Creando namespace 'flights' en catálogo Iceberg...")
    # --- Depuración: imprimir propiedades Spark/Hadoop relacionadas con S3A
    try:
        print("\n🔧 Depuración: propiedades Spark que contienen 's3a' o valores con sufijo 's':")
        conf_items = dict(spark.sparkContext.getConf().getAll())
        for k, v in conf_items.items():
            if 's3a' in k or (isinstance(v, str) and v.endswith('s')):
                print(f"   {k} = {v}")
        # También revisar Hadoop configuration keys (limitadas)
        try:
            hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
            # hadoop_conf.iterator() returns Java iterator; use toArray via JavaConverters if available
            it = hadoop_conf.iterator()
            printed = 0
            while it.hasNext() and printed < 200:
                entry = it.next()
                key = entry.getKey()
                val = entry.getValue()
                if 's3a' in key or (isinstance(val, str) and val.endswith('s')):
                    print(f"   {key} = {val}")
                    printed += 1
        except Exception:
            # best-effort, ignore if Java iteration not accessible
            pass
    except Exception as e:
        print(f"🔧 Depuración fallida: {e}")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.flights")

    # 4. Escribir tabla Iceberg ────────────────────────────────────────────────
    print(f"\n✍️  Escribiendo tabla '{FLIGHTS_TABLE}' en MinIO...")
    print("   (puede tardar según el tamaño del dataset)")

    (
        df.writeTo(FLIGHTS_TABLE)
        .tableProperty("write.format.default",            "parquet")
        .tableProperty("write.parquet.compression-codec", "snappy")
        .createOrReplace()
    )

    # 5. Verificar ─────────────────────────────────────────────────────────────
    count = spark.sql(f"SELECT COUNT(*) as n FROM {FLIGHTS_TABLE}").collect()[0]["n"]
    print(f"\n✅ Registros en Iceberg: {count:,}")
    print("\nMuestra (3 filas):")
    spark.sql(f"SELECT * FROM {FLIGHTS_TABLE} LIMIT 3").show(truncate=True)

    print("\n" + "=" * 60)
    print("  ✅ Punto 1 completado")
    print(f"     Tabla Iceberg : {FLIGHTS_TABLE}")
    print(f"     Ruta MinIO    : s3a://{LAKEHOUSE_BUCKET}/flights/data/")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()