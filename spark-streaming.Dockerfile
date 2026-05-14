FROM eclipse-temurin:17-jdk-jammy
ENV SPARK_VERSION=4.1.1
ENV HADOOP_VERSION=3
ENV SPARK_HOME=/opt/spark
ENV PATH=$SPARK_HOME/bin:$PATH
ENV PROJECT_HOME=/app/project

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl wget tar procps && \
    rm -rf /var/lib/apt/lists/*

COPY spark-local.tgz /tmp/spark.tgz

RUN tar -xzf /tmp/spark.tgz -C /opt && \
    mv /opt/spark-4.1.1-bin-hadoop3 /opt/spark && \
    rm /tmp/spark.tgz

WORKDIR ${PROJECT_HOME}

COPY models/ ${PROJECT_HOME}/models/
COPY flight_prediction/target/scala-2.13/flight_prediction_2.13-0.1.jar ${PROJECT_HOME}/flight_prediction.jar

# Punto 4 — Iceberg + MinIO (opcional, para leer modelos desde S3A)
ENV ICEBERG_PACKAGES=org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262

CMD ["spark-submit", \
     "--class", "es.upm.dit.ging.predictor.MakePrediction", \
     "--master", "local[*]", \
     "--packages", "org.mongodb.spark:mongo-spark-connector_2.13:10.4.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,com.datastax.spark:spark-cassandra-connector_2.13:3.5.1,org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262", \
     "--conf", "spark.hadoop.fs.s3a.endpoint=${MINIO_ENDPOINT}", \
     "--conf", "spark.hadoop.fs.s3a.access.key=${MINIO_ACCESS}", \
     "--conf", "spark.hadoop.fs.s3a.secret.key=${MINIO_SECRET}", \
     "--conf", "spark.hadoop.fs.s3a.path.style.access=true", \
     "--conf", "spark.hadoop.fs.s3a.threads.keepalivetime=60", \
     "--conf", "spark.hadoop.fs.s3a.connection.timeout=200000", \
     "--conf", "spark.hadoop.fs.s3a.connection.establish.timeout=200000", \
     "--conf", "spark.hadoop.fs.s3a.connection.ttl=300000", \
     "--conf", "spark.hadoop.fs.s3a.multipart.purge.age=86400", \
     "--conf", "spark.hadoop.fs.s3a.assumed.role.session.duration=1800000", \
     "/app/project/flight_prediction.jar"]
