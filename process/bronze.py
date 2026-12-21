from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("CartZeus Bronze")
    .master("local[2]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

clicks = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "clicks")
    .option("startingOffsets", "earliest")
    .load()
)

# Keep the original text, even when the JSON is broken.
bronze = clicks.selectExpr(
    "CAST(key AS STRING) AS key",
    "CAST(value AS STRING) AS raw",
    "topic", "partition", "offset", "timestamp AS kafka_time",
)

query = (
    bronze.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", "/data/cartzeus/chk/bronze_clicks")
    .trigger(processingTime="5 seconds")
    .start("/data/cartzeus/bronze/clicks")
)

query.awaitTermination()
