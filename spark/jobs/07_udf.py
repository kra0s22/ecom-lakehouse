"""F2 · 07 - UDF vs pandas_udf vs built-in.

Goal: compare a transformation done with a Python UDF (slow, row by row)
vs a Spark built-in (JVM) vs pandas_udf (vectorized with Arrow).

Run (repo root):
    python spark/jobs/07_udf.py
"""
from __future__ import annotations

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T

from _schemas import PRODUCTS_SCHEMA
from _spark import build_spark

RAW_PRODUCTS = "s3a://raw/source=escuelajs/entity=products/ingest_date=*/part-*.ndjson"


def price_band(price: float) -> str:
    """Plain Python function (row by row)."""
    # 1: "cheap" if price < 50, "mid" if < 100, "expensive" otherwise
    if price < 50:
        return "cheap"
    elif price < 100:
        return "mid"
    else:
        return "expensive"


def main() -> None:
    spark = build_spark("f2-udf")
    df = spark.read.schema(PRODUCTS_SCHEMA).json(RAW_PRODUCTS)

    # 2: Python UDF -> df.withColumn("band", F.udf(price_band, T.StringType())("price"))
    df.withColumn("band", F.udf(price_band, T.StringType())("price")).show()
    # 3: SAME result with built-in -> F.when(F.col("price") < 50, "cheap").when(...).otherwise("expensive")
    #         Compare: which one is faster and why? Does the plan change?
    df.withColumn("band", F.when(F.col("price") < 50, "cheap").when(F.col("price") < 100, "mid")
                  .otherwise("expensive")).show()
    # 4 (optional): pandas_udf version (vectorized with Arrow)
    #         hint: F.pandas_udf(price_band_vectorized, T.StringType())
    df.withColumn("band", F.pandas_udf(lambda s: pd.cut(s, bins=[0, 50, 100, float("inf")]
                                                        , labels=["cheap", "mid", "expensive"])
                                                        , T.StringType())("price")).show()

    spark.stop()


if __name__ == "__main__":
    main()
