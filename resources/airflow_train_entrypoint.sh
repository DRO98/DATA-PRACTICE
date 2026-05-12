#!/usr/bin/env bash
set -euo pipefail

export PYSPARK_PYTHON="${PYSPARK_PYTHON:-python3}"

exec spark-submit \
  --master "${SPARK_MASTER:-local[*]}" \
  --packages "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262" \
  --conf "spark.hadoop.fs.s3a.endpoint=${MINIO_ENDPOINT:-http://minio:9000}" \
  --conf "spark.hadoop.fs.s3a.access.key=${MINIO_ACCESS:-minioadmin}" \
  --conf "spark.hadoop.fs.s3a.secret.key=${MINIO_SECRET:-minioadmin123}" \
  --conf "spark.hadoop.fs.s3a.path.style.access=true" \
  --conf "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem" \
  --conf "spark.driver.host=${POD_IP:-127.0.0.1}" \
  --conf "spark.driver.bindAddress=0.0.0.0" \
  /app/project/resources/train_spark_mllib_model.py
