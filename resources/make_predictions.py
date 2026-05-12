#!/usr/bin/env python

import sys, os, re
import json
import datetime, iso8601

# Pass date and base path to main() from airflow
def main(iso_date, base_path):

  APP_NAME = "make_predictions.py"
  
  # If there is no SparkSession, create the environment
  try:
    sc and spark
  except NameError as e:
    import findspark
    findspark.init()
    import pyspark
    import pyspark.sql
    
    sc = pyspark.SparkContext()
    spark = pyspark.sql.SparkSession(sc).builder.appName(APP_NAME).getOrCreate()
  
  #
  # Load each and every model in the pipeline
  #
  
  from pyspark.ml import PipelineModel
  pipeline_model_path = "{}/models/spark_random_forest_classifier_new".format(base_path)
  
  # Load the unified pipeline model
  try:
      pipeline_model = PipelineModel.load(pipeline_model_path)
  except Exception as e:
      print("No se pudo cargar el PipelineModel. Asegúrate de ejecutar el entrenamiento primero.")
      raise e

  # Load the requests
  # Get today and tomorrow's dates as iso strings to scope query
  today_dt = iso8601.parse_date(iso_date)
  rounded_today = today_dt.date()
  iso_today = rounded_today.isoformat()

  # Build the day's input path: a date based primary key directory structure
  today_input_path = "{}/data/prediction_tasks_daily.json/{}".format(
    base_path,
    iso_today
  )

  from pyspark.sql.types import StringType, IntegerType, DoubleType, DateType, TimestampType
  from pyspark.sql.types import StructType, StructField

  schema = StructType([
    StructField("Carrier", StringType(), True),
    StructField("DayOfMonth", IntegerType(), True),
    StructField("DayOfWeek", IntegerType(), True),
    StructField("DayOfYear", IntegerType(), True),
    StructField("DepDelay", DoubleType(), True),
    StructField("Dest", StringType(), True),
    StructField("Distance", DoubleType(), True),
    StructField("FlightDate", DateType(), True),
    StructField("FlightNum", StringType(), True),
    StructField("Origin", StringType(), True),
    StructField("Timestamp", TimestampType(), True),
  ])
  
  prediction_requests = spark.read.json(today_input_path, schema=schema)
  
  # Adaptar las columnas al pipeline entrenado (que espera UniqueCarrier y DayofMonth)
  from pyspark.sql.functions import col
  prediction_requests = prediction_requests.withColumn("UniqueCarrier", col("Carrier"))
  prediction_requests = prediction_requests.withColumn("DayofMonth", col("DayOfMonth"))
  # En el entrenamiento también se espera Month, de la fecha u on-the-fly.
  from pyspark.sql.functions import month
  prediction_requests = prediction_requests.withColumn("Month", month("FlightDate"))

  prediction_requests.show()

  # Make the prediction using the full pipeline
  try:
      predictions = pipeline_model.transform(prediction_requests)
  except Exception as e:
      print("Error aplicando el pipeline. Posiblemente faltan variables.")
      raise e
  
  # Keep only original cols + prediction (drop internal ML columns)
  cols_to_drop = [c for c in predictions.columns if c.endswith("_idx") or c.endswith("_enc")]
  cols_to_drop.extend(["features", "rawPrediction", "probability"])
  final_predictions = predictions.drop(*cols_to_drop)
  
  # Inspect the output
  final_predictions.show()
  
  # Build the day's output path: a date based primary key directory structure
  today_output_path = "{}/data/prediction_results_daily.json/{}".format(
    base_path,
    iso_today
  )
  
  # Save the output to its daily bucket
  final_predictions.repartition(1).write.mode("overwrite").json(today_output_path)

if __name__ == "__main__":
  main(sys.argv[1], sys.argv[2])
