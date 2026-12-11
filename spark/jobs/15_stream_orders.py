"""F7 - Structured Streaming: Kafka topic `orders` -> Delta (with checkpoint).

Reads the Kafka stream, parses each event's JSON, types it and writes it as a
DELTA table with a checkpoint (offsets + state) => exactly-once.

Run (spark container):
    docker exec spark bash -lc 'cd /opt/jobs && python3 15_stream_orders.py'
"""
from __future__ import annotations

import os

from pyspark.sql import functions as F

from _schemas import ORDER_EVENT_SCHEMA
from _spark import KAFKA_PACKAGE, build_spark

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:29092")
TOPIC = os.environ.get("KAFKA_TOPIC", "orders")
SILVER_PATH = "s3a://silver/stream/orders"
CHECKPOINT_PATH = "s3a://silver/_checkpoints/orders_stream"


def main() -> None:
    spark = build_spark("f7-stream-orders", extra_packages=KAFKA_PACKAGE)

    # 1) Read the Kafka STREAM (columns: key, value(bytes), topic, partition, offset, timestamp).
    #           spark.readStream.format("kafka")
    #            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    #            .option("subscribe", TOPIC)
    #            .option("startingOffsets", "earliest")
    #            .load()
    raw = spark.readStream.format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
        .option("subscribe", TOPIC) \
        .option("startingOffsets", "earliest") \
        .load()

    # 2) Parse: value (bytes) -> JSON with ORDER_EVENT_SCHEMA -> typed columns.
    #       raw.select(F.from_json(F.col("value").cast("string"), ORDER_EVENT_SCHEMA).alias("e"))
    #             .select("e.*")
    #             .withColumn("event_time", F.to_timestamp("event_time"))
    events = raw.select(F.from_json(F.col("value").cast("string"), ORDER_EVENT_SCHEMA).alias("e")) \
        .select("e.*") \
        .withColumn("event_time", F.to_timestamp("event_time"))

    # 3) Write to Delta with a checkpoint and trigger(availableNow=True) (process and STOP).
    #       events.writeStream.format("delta")
    #            .outputMode("append")
    #            .option("checkpointLocation", CHECKPOINT_PATH)
    #            .trigger(availableNow=True)
    #            .start(SILVER_PATH)
    query = events.writeStream.format("delta") \
        .outputMode("append") \
        .option("checkpointLocation", CHECKPOINT_PATH) \
        .trigger(availableNow=True) \
        .start(SILVER_PATH)
    query.awaitTermination()

    # 4) Check: row count in the resulting Delta table.
    total = spark.read.format("delta").load(SILVER_PATH).count()
    print(f"rows in {SILVER_PATH}: {total}")

    spark.stop()


if __name__ == "__main__":
    main()
