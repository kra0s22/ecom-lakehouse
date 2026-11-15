"""F2 · 02 - Narrow vs wide transformations + SHUFFLE.

Goal: trigger a SHUFFLE with groupBy and LOCATE it in the plan with explain().

Run (repo root):
    python spark/jobs/02_products_by_category.py
"""
from __future__ import annotations

from pyspark.sql import functions as F

from _schemas import PRODUCTS_SCHEMA
from _spark import build_spark

RAW_PRODUCTS = "s3a://raw/source=escuelajs/entity=products/ingest_date=*/part-*.ndjson"


def main() -> None:
    spark = build_spark("f2-products-by-category")
    df = spark.read.schema(PRODUCTS_SCHEMA).json(RAW_PRODUCTS)

    # 1: group by category.name -> num_products (count), avg_price (avg)
    num_products_by_category = (
        df.groupBy("category.name")
        .agg(
            F.count("*").alias("num_products"),
            F.avg("price").alias("avg_price"),
        )
    )

    # 2: physical plan -> locate the "Exchange" node (that IS the shuffle)
    num_products_by_category.explain(True)

    # 3: order by num_products desc and show
    num_products_by_category.orderBy(F.desc("num_products")).show(truncate=False)

    # 4: compare with a plan WITHOUT shuffle (narrow: filter + select)
    comparison = df.filter(df.price > 100).select("id", "title", "price")
    comparison.explain(True)

    spark.stop()


if __name__ == "__main__":
    main()
