"""F3 · Inspect the state of the Delta table (after OPTIMIZE/VACUUM).

Run (inside the container):
    docker exec spark bash -lc "cd /opt/jobs && python3 13_inspect.py"
"""
from __future__ import annotations

from delta.tables import DeltaTable

from _spark import build_spark

BRONZE_PRODUCTS = "s3a://bronze/escuelajs/products"


def main() -> None:
    spark = build_spark("f3-inspect")

    print("== DESCRIBE DETAIL (ACTIVE files in the table) ==")
    spark.sql(f"DESCRIBE DETAIL delta.`{BRONZE_PRODUCTS}`").select(
        "format", "numFiles", "sizeInBytes"
    ).show(truncate=False)

    print("== History (versions) ==")
    DeltaTable.forPath(spark, BRONZE_PRODUCTS).history().select("version", "operation").show()

    print("== Current rows ==")
    print(spark.read.format("delta").load(BRONZE_PRODUCTS).count())

    print("== Is version 0 still readable? (time travel) ==")
    try:
        n = spark.read.format("delta").option("versionAsOf", 0).load(BRONZE_PRODUCTS).count()
        print(f"v0 readable: {n} rows")
    except Exception as e:
        print("v0 FAILS (VACUUM removed its files):", str(e).splitlines()[0])

    spark.stop()


if __name__ == "__main__":
    main()
