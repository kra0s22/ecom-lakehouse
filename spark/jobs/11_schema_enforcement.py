"""F3 · 04 - Schema enforcement vs evolution (Delta).

Goal: see that Delta REJECTS an incompatible schema (enforcement) and that you
can explicitly allow adding columns with mergeSchema (evolution).

Run (inside the container):
    docker exec spark -lc "cd /opt/jobs && python3 11_schema_enforcement.py"
"""
from __future__ import annotations

from pyspark.sql import functions as F

from _schemas import PRODUCTS_SCHEMA
from _spark import build_spark

RAW_PRODUCTS = "s3a://raw/source=escuelajs/entity=products/ingest_date=*/part-*.ndjson"
BRONZE_PRODUCTS = "s3a://bronze/escuelajs/products"


def main() -> None:
    spark = build_spark("f3-schema")
    df = spark.read.schema(PRODUCTS_SCHEMA).json(RAW_PRODUCTS).withColumn("new_col", F.lit(1))

    # 1: try APPEND with the extra column WITHOUT evolution -> must FAIL (enforcement).
    #         df.write.format("delta").mode("append").save(BRONZE_PRODUCTS)
    try:
        df.write.format("delta").mode("append").save(BRONZE_PRODUCTS)
    except Exception as e:
        print(f"Expected error: {e}")
    # 2: retry WITH evolution:
    #         df.write.format("delta").mode("append").option("mergeSchema", "true").save(BRONZE_PRODUCTS)
    df.write.format("delta").mode("append").option("mergeSchema", "true").save(BRONZE_PRODUCTS)
    # 3: check that 'new_col' now exists in the table (printSchema or select)
    spark.read.format("delta").load(BRONZE_PRODUCTS).printSchema()

    spark.stop()


if __name__ == "__main__":
    main()
