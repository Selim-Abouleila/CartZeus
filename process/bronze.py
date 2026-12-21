from pyspark.sql import SparkSession

BRONZE = "/data/cartzeus/bronze/clicks"


def get_spark():
    return (
        SparkSession.builder.appName("CartZeus")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def start_bronze(spark):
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

    # Silver can start before the first Kafka message arrives.
    empty = spark.createDataFrame([], bronze.schema)
    empty.write.format("delta").mode("ignore").save(BRONZE)

    return (
        bronze.writeStream.format("delta")
        .queryName("bronze")
        .outputMode("append")
        .option("checkpointLocation", "/data/cartzeus/chk/bronze_clicks")
        .trigger(processingTime="5 seconds")
        .start(BRONZE)
    )


if __name__ == "__main__":
    start_bronze(get_spark()).awaitTermination()
