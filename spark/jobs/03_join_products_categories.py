"""F2 · 03 - Joins: broadcast vs sort-merge.

Goal: join products with categories and see in the plan whether the join is a
BroadcastHashJoin (no shuffle of the big side) or a SortMergeJoin (with shuffle).

Run (repo root):
    python spark/jobs/03_join_products_categories.py
"""
from __future__ import annotations

from pyspark.sql import functions as F

from _schemas import CATEGORIES_SCHEMA, PRODUCTS_SCHEMA
from _spark import build_spark

RAW_PRODUCTS = "s3a://raw/source=escuelajs/entity=products/ingest_date=*/part-*.ndjson"
RAW_CATEGORIES = "s3a://raw/source=escuelajs/entity=categories/ingest_date=*/part-*.ndjson"


def main() -> None:
    spark = build_spark("f2-join")
    products = spark.read.schema(PRODUCTS_SCHEMA).json(RAW_PRODUCTS)
    categories = spark.read.schema(CATEGORIES_SCHEMA).json(RAW_CATEGORIES)

    # 1: join products (on products.category.id) with categories (on id)
    #         hint: products.select("id","title","price", F.col("category.id").alias("category_id")).join(...)
    left = products.select(
        "id", "title", "price", F.col("category.id").alias("category_id")
    )
    merged = left.join(categories, left.category_id == categories.id, "inner")
    # 2: show the plan and LOOK for the join type: BroadcastHashJoin or SortMergeJoin
    merged.explain(True)
    # 3: force broadcast with F.broadcast(categories) and compare the plan
    merged_broadcast = left.join(F.broadcast(categories), left.category_id == categories.id, "inner")
    merged_broadcast.explain(True)
    # 4 (optional): disable broadcast with .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    #         and observe that it becomes a SortMergeJoin
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    merged_no_broadcast = left.join(categories, left.category_id == categories.id, "inner")
    merged_no_broadcast.explain(True)

    spark.stop()


if __name__ == "__main__":
    main()
