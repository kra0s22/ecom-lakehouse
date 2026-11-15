"""F2 · 01 - Read raw (products) with an EXPLICIT SCHEMA and show lazy evaluation.

Goal: read s3a://raw/.../entity=products/... with an explicit schema and observe
that transformations execute NOTHING until there is an ACTION.

Run (repo root, venv active):
    python spark/jobs/01_read_raw.py
Note: the 1st run downloads the S3A JARs from Maven (~1-2 min).
"""
from __future__ import annotations

from pyspark.sql import types as T

from _spark import build_spark

RAW_PRODUCTS = "s3a://raw/source=escuelajs/entity=products/ingest_date=*/part-*.ndjson"


# 1: define PRODUCTS_SCHEMA (a StructType) with the fields:
#   id (int), title (str), slug (str), price (double), description (str),
#   category (STRUCT anidado: id int, name str, slug str, image str, creationAt str, updatedAt str),
#   images (ARRAY<str>), creationAt (str), updatedAt (str)
PRODUCTS_SCHEMA = T.StructType([
    T.StructField("id", T.IntegerType(), True),
    T.StructField("title", T.StringType(), True),
    T.StructField("slug", T.StringType(), True),
    T.StructField("price", T.DoubleType(), True),
    T.StructField("description", T.StringType(), True),
    T.StructField("category", T.StructType([
        T.StructField("id", T.IntegerType(), True),
        T.StructField("name", T.StringType(), True),
        T.StructField("slug", T.StringType(), True),
        T.StructField("image", T.StringType(), True),
        T.StructField("creationAt", T.StringType(), True),
        T.StructField("updatedAt", T.StringType(), True)
    ]), True),
    T.StructField("images", T.ArrayType(T.StringType()), True),
    T.StructField("creationAt", T.StringType(), True),
    T.StructField("updatedAt", T.StringType(), True)
])


def main() -> None:
    spark = build_spark()

    # 2: read the data with the explicit schema
    df = spark.read.schema(PRODUCTS_SCHEMA).json(RAW_PRODUCTS)

    # 3: print the schema (does not trigger a job: it only shows the plan)
    df.printSchema()

    # 4: count the records (ACTION: triggers a job)
    print(df.count())

    # 5: show the first records
    df.show(5, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
