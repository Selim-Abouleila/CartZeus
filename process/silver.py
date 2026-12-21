from pyspark.sql import functions as F

from bronze import BRONZE, get_spark, start_bronze

SILVER = "/data/cartzeus/silver/clicks"

SCHEMA = """
    event_id STRING, event_time TIMESTAMP, user_id STRING,
    session_id STRING, event_type STRING, product_id STRING,
    category STRING, country STRING, amount DECIMAL(18, 2),
    _corrupt_record STRING
"""


def clean(bronze):
    parsed = bronze.select(F.from_json("raw", SCHEMA).alias("e")).select("e.*")

    # Views and cart additions can have no amount.
    valid = parsed.filter(
        F.col("_corrupt_record").isNull()
        & (F.trim("event_id") != "")
        & (F.trim("user_id") != "")
        & F.col("event_time").isNotNull()
        & F.col("event_type").isin("view", "add_to_cart", "purchase")
        & ((F.col("event_type") != "purchase") | (F.col("amount") > 0))
    ).drop("_corrupt_record")

    return (
        valid.withWatermark("event_time", "6 minutes")
        .dropDuplicatesWithinWatermark(["event_id"])
    )


def start_silver(spark):
    bronze = spark.readStream.format("delta").load(BRONZE)
    return (
        clean(bronze).writeStream.format("delta")
        .queryName("silver")
        .outputMode("append")
        .option("checkpointLocation", "/data/cartzeus/chk/silver_clicks")
        .trigger(processingTime="5 seconds")
        .start(SILVER)
    )


if __name__ == "__main__":
    spark = get_spark()
    try:
        start_bronze(spark)
        start_silver(spark)
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()
