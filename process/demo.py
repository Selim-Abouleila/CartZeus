"""Run the M1 pipeline on a small, isolated set of shopping events."""
import json
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka.admin import AdminClient, NewTopic

from bronze import BRONZE, get_spark, start_bronze
from silver import SILVER, start_silver

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab" / "simulator"))
from simulator import BAD_PAYLOAD, demo_messages, parse_args, publish


def run_streams(spark):
    bronze = start_bronze(spark)
    silver = start_silver(spark)
    try:
        # Wait for the messages to reach Bronze before checking Silver.
        bronze.processAllAvailable()
        silver.processAllAvailable()
        return bronze.id, silver.id
    finally:
        silver.stop()
        bronze.stop()


def check_tables(spark, messages, copies):
    # This demo has at most 48 rows. Compare each record.
    bronze = spark.read.format("delta").load(BRONZE).select("key", "raw").collect()
    if len(bronze) != 24 * copies:
        raise SystemExit(f"FAIL  Bronze expected {24 * copies} messages, got {len(bronze)}.")
    if Counter((row.key, row.raw) for row in bronze) != Counter(messages * copies):
        raise SystemExit("FAIL  Bronze changed a Kafka key or message.")

    silver = spark.read.format("delta").load(SILVER).select("event_id").collect()
    expected = [json.loads(raw)["event_id"] for _, raw in messages if raw != BAD_PAYLOAD]
    if len(expected) != 23 or len(set(expected)) != 21:
        raise SystemExit("FAIL  The demo needs one broken message and two retries.")
    if len(silver) != 21:
        raise SystemExit(f"FAIL  Silver expected 21 purchases, got {len(silver)}.")
    if {row.event_id for row in silver} != set(expected):
        raise SystemExit("FAIL  Silver purchase IDs do not match the demo.")

    print(f"PASS  Bronze {len(bronze)}  |  Silver {len(silver)}")


def main():
    args = parse_args(["--demo", "--bootstrap", "kafka:9092"])
    kafka = AdminClient({"bootstrap.servers": args.bootstrap})
    topic = NewTopic(args.topic, num_partitions=3, replication_factor=1)
    kafka.create_topics([topic])[args.topic].result(timeout=30)

    messages = list(demo_messages(datetime(2026, 12, 17, 14, tzinfo=timezone.utc)))
    print("CartZeus  /  M1 demo")
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        print("1/3  First run with two retries and one broken message")
        publish(messages, args)
        first = run_streams(spark)
        check_tables(spark, messages, 1)

        print("2/3  Restart from checkpoints")
        if run_streams(spark) != first:
            raise SystemExit("FAIL  Spark did not resume both queries from their checkpoints.")
        check_tables(spark, messages, 1)

        print("3/3  Replay the same messages")
        publish(messages, args)
        run_streams(spark)
        check_tables(spark, messages, 2)
    finally:
        spark.stop()

    print("All M1 checks passed.")


if __name__ == "__main__":
    main()
