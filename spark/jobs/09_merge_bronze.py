"""F3 · 02 - MERGE (idempotent upsert) in Delta.

Goal: upsert products into bronze with a MERGE on the natural key (id) and
last-write-wins by updatedAt. Re-run -> same result (idempotent).

Run (inside the container):
    docker exec spark bash -lc "cd /opt/jobs && python3 09_merge_bronze.py"
"""
from __future__ import annotations

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from _schemas import PRODUCTS_SCHEMA
from _spark import build_spark

RAW_PRODUCTS = "s3a://raw/source=escuelajs/entity=products/ingest_date=*/part-*.ndjson"
BRONZE_PRODUCTS = "s3a://bronze/escuelajs/products"


def main() -> None:
    spark = build_spark("f3-merge-bronze")
    target = DeltaTable.forPath(spark, BRONZE_PRODUCTS)

    # source: raw + a simulated change (we bump product id=2 price by +999)
    source = spark.read.schema(PRODUCTS_SCHEMA).json(RAW_PRODUCTS)
    source = source.withColumn(
        "price", F.when(F.col("id") == 2, F.col("price") + 999).otherwise(F.col("price"))
    )

    # 1: MERGE by id:
    #   (target.alias("t").merge(source.alias("s"), "t.id = s.id")
    #      .whenMatchedUpdateAll(condition="s.updatedAt >= t.updatedAt")
    #      .whenNotMatchedInsertAll()
    #      .execute())
    (
        target.alias("t")
        .merge(source.alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll(condition="s.updatedAt >= t.updatedAt")
        .whenNotMatchedInsertAll()
        .execute())
    # 2: show the price of id=2 in bronze (it must be the NEW one)
    target.toDF().filter("id = 2").show()
    # 3: run the MERGE again -> check the result does NOT change (idempotent)
    (
        target.alias("t")
        .merge(source.alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll(condition="s.updatedAt >= t.updatedAt")
        .whenNotMatchedInsertAll()
        .execute())
    (
            target.alias("t")
            .merge(source.alias("s"), "t.id = s.id")
            .whenMatchedUpdateAll(condition="s.updatedAt >= t.updatedAt")
            .whenNotMatchedInsertAll()
            .execute())
    

    spark.stop()


if __name__ == "__main__":
    main()
