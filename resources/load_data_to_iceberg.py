import sys, os
from pyspark.sql import SparkSession

def load_data_to_iceberg():

    
    # Arrancar Spark con las dependencias necesarias para Iceberg y AWS S3
    spark = SparkSession.builder \
        .appName("LoadDataToIcebergMinio") \
        .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.13:1.9.2,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262") \
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config("spark.sql.catalog.local_lakehouse", "org.apache.iceberg.spark.SparkCatalog") \
        .config("spark.sql.catalog.local_lakehouse.type", "hadoop") \
        .config("spark.sql.catalog.local_lakehouse.warehouse", "s3a://agile-data-science/warehouse") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://127.0.0.1:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()
    
    base_path = os.environ.get('PROJECT_HOME', '/home/alejandro.cuevas/practica_creativa')
    
    print("\n--- 1. Loading Flight Delay Features into Iceberg ---")
    flights_data_path = f"{base_path}/data/simple_flight_delay_features.jsonl.bz2"
    print(f"Reading from {flights_data_path}...")
    
    flights_df = spark.read.json(flights_data_path)
    
    print("Writing to Iceberg table: local_lakehouse.db.flights...")
    flights_df.write \
        .format("iceberg") \
        .mode("overwrite") \
        .save("local_lakehouse.db.flights")
    print("Flight delays table created successfully.")
    
    print("\n--- 2. Loading Distances into Iceberg ---")
    distances_data_path = f"{base_path}/data/origin_dest_distances.jsonl"
    print(f"Reading from {distances_data_path}...")
    
    distances_df = spark.read.json(distances_data_path)
    
    print("Writing to Iceberg table: local_lakehouse.db.distances...")
    distances_df.write \
        .format("iceberg") \
        .mode("overwrite") \
        .save("local_lakehouse.db.distances")
    print("Distances table created successfully.")
    
    print("\n\n✅ Data successfully migrated to MinIO (Iceberg format)!")
    spark.stop()

if __name__ == "__main__":
    load_data_to_iceberg()
