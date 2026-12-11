"""F2 · 04 - Caching / persist: reuse computation across several ACTIONS.

Goal: see that several ACTIONS on the same DataFrame RECOMPUTE it every time
(and re-read from S3)... unless you cache it.

Run (repo root):
    python spark/jobs/04_caching.py
"""
from __future__ import annotations

from pyspark.sql import functions as F

from _schemas import PRODUCTS_SCHEMA
from _spark import build_spark

RAW_PRODUCTS = "s3a://raw/source=escuelajs/entity=products/ingest_date=*/part-*.ndjson"


def main() -> None:
    spark = build_spark("f2-caching")
    df = spark.read.schema(PRODUCTS_SCHEMA).json(RAW_PRODUCTS).filter(F.col("price") > 0)

    # 1: run 2 ACTIONS WITHOUT cache (e.g. count() and an aggregation) and observe
    #         that Spark recomputes/re-reads twice (look at the jobs/stages in the log)
    count = df.count()
    print(f"count (no cache) = {count}")
    print(df.agg(F.avg("price").alias("avg_price")).collect())
    # 2: df.cache(); run the 2 actions again -> the 2nd one reuses the cache
    df.cache()
    count_cached = df.count()
    print(f"count (cached) = {count_cached}")
    print(df.agg(F.avg("price").alias("avg_price")).collect())
    # 3: print df.explain(True) and look for "InMemoryRelation" (that IS the cache)
    df.explain(True)
    # 4: release it with df.unpersist()
    df.unpersist()

    spark.stop()


if __name__ == "__main__":
    main()
