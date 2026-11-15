"""F2 · 05 - AQE (Adaptive Query Execution).

Goal: see how AQE RE-OPTIMIZES the plan at runtime, especially coalescing the
200 default shuffle partitions when the data is small.

Run (repo root):
    python spark/jobs/05_aqe.py
"""
from __future__ import annotations

from pyspark.sql import functions as F

from _schemas import PRODUCTS_SCHEMA
from _spark import build_spark

RAW_PRODUCTS = "s3a://raw/source=escuelajs/entity=products/ingest_date=*/part-*.ndjson"


def main() -> None:
    spark = build_spark("f2-aqe")
    df = spark.read.schema(PRODUCTS_SCHEMA).json(RAW_PRODUCTS)

    # AQE ON (default in Spark 3.2+)
    grouped = df.groupBy("category.name").agg(F.count("*").alias("n"))
    adaptive_plan = grouped.collect()  # 1: triggers a job; observe in the log that AQE coalesced the partitions
    grouped.explain(True)   # 1: look for "AdaptiveSparkPlan" and the Exchange partition count


    # AQE OFF
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    grouped_off = df.groupBy("category.name").agg(F.count("*").alias("n"))
    non_adaptive_plan = grouped_off.collect()  # 2: triggers a job; observe in the log that it did NOT coalesce
    grouped_off.explain(True)  # 2: compare the Exchange partition count

    compare = adaptive_plan == non_adaptive_plan
    print(f"Are the results equal? {compare}")
    if not compare:
        print("AQE ON results:")
        for row in adaptive_plan:
            print(row)
        print("AQE OFF results:")
        for row in non_adaptive_plan:
            print(row)
    spark.stop()


if __name__ == "__main__":
    main()
