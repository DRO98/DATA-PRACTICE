FROM apache/spark:4.1.1
USER root

# Pre-install connector JARs needed by MakePrediction in --deploy-mode cluster.
# In standalone cluster mode, --packages are downloaded by the DriverWrapper but
# are NOT distributed to executor JVMs. Pre-installing them here ensures all
# executor processes find the classes at startup via /opt/spark/jars/*.
# hadoop-aws + aws-java-sdk-bundle enable s3a:// model loading from MinIO.
# Spark 4.1.1 uses Ivy 2.5.3 which stores JARs in /root/.ivy2.5.2/jars/
RUN echo 'import sys; sys.exit(0)' > /tmp/noop.py && \
    /opt/spark/bin/spark-submit \
        --master "local[1]" \
        --packages "org.mongodb.spark:mongo-spark-connector_2.13:10.4.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,com.datastax.spark:spark-cassandra-connector_2.13:3.5.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262" \
        /tmp/noop.py 2>&1 && \
    find /root/.ivy2.5.2/jars/ -name "*.jar" \
        ! -name "scala-library*" \
        ! -name "scala-reflect*" \
        ! -name "slf4j*" \
        ! -name "log4j*" \
        -exec cp -n {} /opt/spark/jars/ \; && \
    rm -f /tmp/noop.py

# JAR needed when DriverWrapper launches MakePrediction on this worker pod
RUN mkdir -p /app/project
COPY flight_prediction/target/scala-2.13/flight_prediction_2.13-0.1.jar /app/project/flight_prediction.jar

USER 185
