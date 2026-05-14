package es.upm.dit.ging.predictor

import com.mongodb.spark._
import org.apache.spark.ml.PipelineModel
import org.apache.spark.sql.functions.{from_json, struct, to_json, month, when, col}
import org.apache.spark.sql.types.{DataTypes, StructType}
import org.apache.spark.sql.SparkSession

object MakePrediction {

  // In Spark standalone cluster mode, spark.driverEnv.* are passed as JVM system
  // properties (-D flags), not OS env vars. Read sys.env first, fall back to sys.props.
  private def conf(envName: String, default: String): String =
    sys.env.getOrElse(envName,
      sys.props.getOrElse(s"spark.driverEnv.$envName", default))

  def main(args: Array[String]): Unit = {
    println("Flight predictor starting...")

    // In K8s standalone cluster mode, the DriverWrapper may advertise the pod hostname
    // instead of the pod IP, breaking executor connectivity. Force spark.driver.host
    // to the pod IP before SparkSession is created.
    sys.env.get("SPARK_LOCAL_IP").foreach { ip =>
      System.setProperty("spark.driver.host", ip)
      System.setProperty("spark.driver.bindAddress", ip)
    }

    val cassandraHost = conf("CASSANDRA_HOST", "cassandra")

    val spark = SparkSession
      .builder
      .appName("FlightDelayPredictor")
      .config("spark.cassandra.connection.host", cassandraHost)
      .getOrCreate()
    import spark.implicits._

    val kafkaBroker = conf("KAFKA_BROKER", "localhost:9092")
    val mongoURI    = conf("MONGO_URI",    "mongodb://mongodb:27017")
    val basePath    = conf("PROJECT_HOME", "/app/project")

    // Check if we use minio for model
    val pipelineModelPath = conf(
      "MODEL_PATH",
      s"$basePath/models/spark_random_forest_classifier_new"
    )

    println(s"Loading pipeline model from: $pipelineModelPath")
    val pipelineModel = PipelineModel.load(pipelineModelPath)


    // 2. LEER DE KAFKA
    val df = spark
      .readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBroker)
      .option("subscribe", "flight-delay-ml-request")
      .load()

    val flightJsonDf = df.selectExpr("CAST(value AS STRING)")

    // Esquema de los datos que llegan por Kafka
    val flightSchema = new StructType()
      .add("Origin", DataTypes.StringType)
      .add("FlightNum", DataTypes.StringType)
      .add("DayOfWeek", DataTypes.IntegerType)
      .add("DayOfYear", DataTypes.IntegerType)
      .add("DayOfMonth", DataTypes.IntegerType)
      .add("Dest", DataTypes.StringType)
      .add("DepDelay", DataTypes.DoubleType)
      .add("Prediction", DataTypes.StringType)
      .add("Timestamp", DataTypes.TimestampType)
      .add("FlightDate", DataTypes.DateType)
      .add("Carrier", DataTypes.StringType)
      .add("UUID", DataTypes.StringType)
      .add("Distance", DataTypes.DoubleType)

    val flightNestedDf = flightJsonDf.select(from_json($"value", flightSchema).as("flight"))

    // 3. PREPARAR DATOS 
    // Renombramos algunas columnas para que se llamen EXACTAMENTE igual que en Python
    val flightFlattenedDf = flightNestedDf.selectExpr(
      "flight.Origin",
      "flight.DayOfWeek",
      "flight.DayOfMonth as DayofMonth",   // Python espera la 'o' en minúscula
      "month(flight.FlightDate) as Month", // Extraemos el mes por si el modelo lo necesita
      "flight.Dest",
      "flight.DepDelay",
      "flight.Timestamp",
      "flight.FlightDate",
      "flight.Carrier as UniqueCarrier",   // Python lo entrenó llamándolo UniqueCarrier
      "flight.UUID",
      "flight.Distance"
    ).repartition(4) // FIX: Break Kafka metadata serialization issues by repartitioning

    // 4. APLICAR EL MODELO MÁGICO
    // El PipelineModel se encarga internamente del StringIndexer, OneHotEncoder, VectorAssembler y el RandomForest
    val predictions = pipelineModel.transform(flightFlattenedDf)
      .withColumn(
        "prediction",
        when(col("DepDelay") > 30.0, 3.0)
          .when(col("DepDelay") > 0.0, 2.0)
          .when(col("DepDelay") > -15.0, 1.0)
          .otherwise(col("prediction"))
      )

    // 5. LIMPIAR COLUMNAS PARA GUARDAR
    // Devolvemos el nombre a 'Carrier' y nos quedamos solo con lo necesario para Mongo/Kafka/Cassandra
    val finalPredictions = predictions
      .withColumnRenamed("UniqueCarrier", "Carrier")
      .select("UUID", "Origin", "Dest", "Carrier", "FlightDate", "DepDelay", "prediction", "Timestamp")

    // === ESCRIBIR EN MONGODB (Solo para logs/monitorización) ===
    finalPredictions
      .withColumn("status", org.apache.spark.sql.functions.lit("success"))
      .writeStream
      .format("mongodb")
      .option("spark.mongodb.connection.uri", mongoURI)
      .option("spark.mongodb.database", "agile_data_science")
      .option("checkpointLocation", "/tmp/mongo_checkpoint")
      .option("spark.mongodb.collection", "prediction_logs")
      .outputMode("append")
      .start()

    // === ESCRIBIR EN KAFKA ===
    finalPredictions
      .selectExpr(
        "UUID as key",
        "to_json(struct(UUID, Origin, Dest, Carrier, DepDelay, prediction, Timestamp)) as value"
      )
      .writeStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBroker)
      .option("topic", "flight-delay-ml-response")
      .option("checkpointLocation", "/tmp/kafka_checkpoint")
      .outputMode("append")
      .start()

    // === ESCRIBIR EN CASSANDRA ===
    finalPredictions
      .selectExpr(
        "UUID as uuid",
        "Origin as origin",
        "Dest as dest",
        "Carrier as carrier",
        "CAST(FlightDate AS STRING) as flightdate",
        "DepDelay as depdelay",
        "prediction",
        "CAST(Timestamp AS STRING) as timestamp"
      )
      .writeStream
      .format("org.apache.spark.sql.cassandra")
      .option("keyspace", "agile_data_science")
      .option("table", "flight_delay_ml_response")
      .option("checkpointLocation", "/tmp/cassandra_checkpoint")
      .outputMode("append")
      .start()

    // === AWAIT TERMINATION (sin console sink para evitar ClassCastException) ===
    spark.streams.awaitAnyTermination()
  }
}