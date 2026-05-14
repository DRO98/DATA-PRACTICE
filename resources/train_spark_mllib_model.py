#!/usr/bin/env python3
"""
train_spark_mllib_model.py  (versión Lakehouse — Puntos 1 y 4)
===============================================================
Entrena el modelo RandomForest leyendo desde Iceberg (MinIO).

UBICACIÓN EN EL REPO: practica_creativa/resources/train_spark_mllib_model.py
  (reemplaza el fichero original en el mismo path)

FIX: usa iceberg-spark-runtime-4.0_2.13:1.10.1 (compatible con Spark 4.1.1)
     El runtime 3.5 da NoSuchMethodError: SQLContext.conf() en Spark 4.x

Uso (desde la raíz del proyecto):
  bash run_lakehouse.sh train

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
    resources/train_spark_mllib_model.py
"""

import os
import sys
import shutil
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import StringIndexer, VectorAssembler, OneHotEncoder
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
)
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

# ── Configuración ─────────────────────────────────────────────────────────────
PROJECT_HOME     = os.environ.get("PROJECT_HOME", "/home/alejandro.cuevas/practica_creativa")
MINIO_ENDPOINT   = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS     = os.environ.get("MINIO_ACCESS", "minioadmin")
MINIO_SECRET     = os.environ.get("MINIO_SECRET", "minioadmin123")
LAKEHOUSE_BUCKET = "lakehouse"

# Tabla Iceberg de entrada (creada por setup_lakehouse.py)
FLIGHTS_TABLE = "lakehouse.flights.data"

# Ruta local donde MakePrediction.scala espera el modelo (base_path + /models/...)
# Ajusta el nombre si tu scala usa otro directorio de modelo
MODEL_LOCAL_PATH = os.path.join(PROJECT_HOME, "models", "spark_random_forest_classifier_new")

# Copia adicional en MinIO (Punto 4 — Lakehouse)
MODEL_S3_PATH = f"s3a://{LAKEHOUSE_BUCKET}/models/spark_random_forest_classifier_new"


def create_spark_session():
    return (
        SparkSession.builder
        .appName("TrainFlightDelayModel_Lakehouse")
        # ── Iceberg (4.0 runtime para Spark 4.x) ─────────────────────────
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse",
                "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse",
                f"s3a://{LAKEHOUSE_BUCKET}/")
        # ── MinIO / S3A ───────────────────────────────────────────────────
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
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory",   "4g")
        .config("spark.executor.memory", "4g")
        .getOrCreate()
    )


def load_from_lakehouse(spark):
    """Lee datos de vuelos desde la tabla Iceberg en MinIO."""
    print(f"\n📖 Leyendo datos desde Lakehouse: {FLIGHTS_TABLE}")
    try:
        count = spark.sql(
            f"SELECT COUNT(*) as n FROM {FLIGHTS_TABLE}"
        ).collect()[0]["n"]
        print(f"   ✅ {count:,} registros disponibles")
    except Exception as e:
        print(f"\n❌ Error al acceder a {FLIGHTS_TABLE}: {e}")
        print("   Ejecuta primero: bash run_lakehouse.sh setup")
        sys.exit(1)
    return spark.sql(f"SELECT * FROM {FLIGHTS_TABLE}")


def prepare_features(df):
    """Crea la columna label y selecciona features."""
    from pyspark.sql.functions import hour, minute, unix_timestamp, to_timestamp
    
    print("\n🔧 Preparando features...")

    # Convertir CRSDepTime y CRSArrTime de ISO timestamp a hora (0-1440 minutos)
    if "CRSDepTime" in df.columns:
        try:
            df = df.withColumn("CRSDepTime_ts", to_timestamp("CRSDepTime"))
            df = df.withColumn("CRSDepTime", hour("CRSDepTime_ts") * 60 + minute("CRSDepTime_ts"))
            df = df.drop("CRSDepTime_ts")
        except:
            pass  # Si ya es numérico, ignorar
    
    if "CRSArrTime" in df.columns:
        try:
            df = df.withColumn("CRSArrTime_ts", to_timestamp("CRSArrTime"))
            df = df.withColumn("CRSArrTime", hour("CRSArrTime_ts") * 60 + minute("CRSArrTime_ts"))
            df = df.drop("CRSArrTime_ts")
        except:
            pass  # Si ya es numérico, ignorar

    delay_col = "ArrDelay" if "ArrDelay" in df.columns else ("DepDelay" if "DepDelay" in df.columns else None)
    if not delay_col:
        raise ValueError("No se encontró columna ArrDelay ni DepDelay")

    # Mapeo a las 4 clases esperadas por el frontend:
    # 0 = Early (<= -15)
    # 1 = Slightly Early (-15 < delay <= 0)
    # 2 = Slightly Late (0 < delay <= 30)
    # 3 = Very Late (> 30)
    df = df.withColumn("label", 
                       when(col(delay_col) <= -15.0, 0.0)
                       .when(col(delay_col) <= 0.0, 1.0)
                       .when(col(delay_col) <= 30.0, 2.0)
                       .otherwise(3.0))

    df = df.dropna(subset=["label"])

    cat_cols = [c for c in ["UniqueCarrier", "Origin", "Dest"] if c in df.columns]
    num_cols = [c for c in ["DayOfWeek", "DayofMonth", "Month",
                              "Distance", "DepDelay"]
                if c in df.columns]

    # Un único fillna con dict evita N nodos extra en el plan lógico de Spark.
    df = df.fillna({c: 0 for c in num_cols})

    # === BALANCEO DE CLASES (NUEVO) ===
    # Ya que ahora tenemos 4 clases, removeremos el balanceo o lo dejamos uniforme
    df = df.withColumn("classWeight", when(col("label") == 1.0, 1.0).otherwise(1.0))

    print(f"   Categóricas : {cat_cols}")
    print(f"   Numéricas   : {num_cols}")
    
    # Asegúrate de retornar la nueva columna "classWeight" aunque no estemos pasando la lista directamente
    return df, cat_cols, num_cols


def build_pipeline(cat_cols, num_cols):
    stages = []

    # StringIndexer
    idx_cols = []
    for c in cat_cols:
        stages.append(StringIndexer(inputCol=c, outputCol=f"{c}_idx",
                                    handleInvalid="keep"))
        idx_cols.append(f"{c}_idx")

    # OneHotEncoder
    enc_cols = []
    if idx_cols:
        stages.append(OneHotEncoder(
            inputCols=idx_cols,
            outputCols=[f"{c}_enc" for c in idx_cols]
        ))
        enc_cols = [f"{c}_enc" for c in idx_cols]

    # VectorAssembler
    stages.append(VectorAssembler(
        inputCols=num_cols + enc_cols,
        outputCol="features",
        handleInvalid="keep"
    ))

    # RandomForest con peso de clases
    stages.append(RandomForestClassifier(
        featuresCol="features",
        labelCol="label",
        weightCol="classWeight",  # Usar los pesos para balancear
        numTrees=20,
        maxDepth=10,
        seed=42
    ))

    return Pipeline(stages=stages)


def save_model(model):
    """Guarda el modelo en MinIO (Punto 4) y localmente (compatibilidad .scala)."""

    # 1. MinIO — Lakehouse
    print(f"\n💾 Guardando modelo en MinIO : {MODEL_S3_PATH}")
    try:
        model.write().overwrite().save(MODEL_S3_PATH)
        print("   ✅ Guardado en MinIO")
    except Exception as e:
        print(f"   ⚠️  Error MinIO: {e}")

    # 2. Local — para que MakePrediction.scala lo encuentre sin cambios
    print(f"\n💾 Guardando modelo local   : {MODEL_LOCAL_PATH}")
    shutil.rmtree(MODEL_LOCAL_PATH, ignore_errors=True)
    os.makedirs(os.path.dirname(MODEL_LOCAL_PATH), exist_ok=True)
    try:
        model.write().overwrite().save(MODEL_LOCAL_PATH)
        print("   ✅ Guardado localmente")
    except Exception as e:
        print(f"   ⚠️  Error local: {e}")


def main():
    print("=" * 65)
    print("  Puntos 1+4 — Entrenamiento desde Lakehouse (Iceberg + MinIO)")
    print("=" * 65)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    print(f"\n✅ SparkSession OK (Spark {spark.version})")

    df = load_from_lakehouse(spark)
    df, cat_cols, num_cols = prepare_features(df)

    print("\n✂️  Split 80/20...")
    train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)
    # Cache antes de contar: evita releer desde Iceberg en el count() Y en el fit().
    train_df.cache()
    test_df.cache()
    print(f"   Train: {train_df.count():,} | Test: {test_df.count():,}")

    print("\n🏋️  Entrenando RandomForest...")
    model = build_pipeline(cat_cols, num_cols).fit(train_df)
    print("   ✅ Completado")

    print("\n📊 Evaluando en test set...")
    # Cache de preds: los dos evaluadores comparten la misma pasada de inferencia.
    preds = model.transform(test_df).cache()
    preds.count()  # materializa el cache antes de evaluar

    acc = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction",
        metricName="accuracy"
    ).evaluate(preds)

    f1 = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction",
        metricName="f1"
    ).evaluate(preds)

    preds.unpersist()
    
    print(f"   Accuracy: {acc:.4f} | F1: {f1:.4f}")

    save_model(model)

    uri = os.environ.get("MLFLOW_TRACKING_URI")
    if uri:
        try:
            import mlflow

            mlflow.set_tracking_uri(uri)
            with mlflow.start_run(run_name="spark_rf_flights"):
                mlflow.log_metric("f1", float(f1))
                mlflow.log_metric("accuracy", float(acc))
                mlflow.log_param("spark_version", spark.version)
                mlflow.log_param("flights_table", FLIGHTS_TABLE)
            print(f"\n📈 Métricas registradas en MLflow ({uri})")
        except Exception as e:
            print(f"\n⚠️  MLflow opcional no disponible: {e}")

    print("\n" + "=" * 65)
    print("  ✅ Puntos 1+4 completados")
    print(f"     Modelo MinIO  : {MODEL_S3_PATH}")
    print(f"     Modelo local  : {MODEL_LOCAL_PATH}")
    print(f"     Accuracy: {acc:.4f} | F1: {f1:.4f}")
    print("=" * 65)

    spark.stop()


if __name__ == "__main__":
    main()