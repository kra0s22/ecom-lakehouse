"""F3 · 03 - Time travel in Delta.

Goal: read EARLIER versions of the Delta table (versionAsOf / timestampAsOf)
and see that the MERGE created a new version.

Run (inside the container):
    docker exec spark bash -lc "cd /opt/jobs && python3 10_time_travel.py"
"""
from __future__ import annotations

from delta.tables import DeltaTable

from _spark import build_spark

BRONZE_PRODUCTS = "s3a://bronze/escuelajs/products"


def price_of(spark, version: int) -> None:
    df = (spark.read.format("delta").option("versionAsOf", version).load(BRONZE_PRODUCTS)
          .where("id = 2").select("id", "price", "updatedAt"))
    print(f"--- version {version} ---")
    df.show(truncate=False)


def main() -> None:
    spark = build_spark("f3-time-travel")

    # 1: show the price of id=2 in version 0 and version 1
    #         price_of(spark, 0); price_of(spark, 1)
    price_of(spark, 0)
    price_of(spark, 1)
    # 2: print the history (DeltaTable.forPath(...).history().show(truncate=False))
    (
        DeltaTable.forPath(spark, BRONZE_PRODUCTS)
        .history()
        .select("version", "timestamp", "operation", "operationMetrics")
        .show(truncate=False)
    )
    # 3 (optional): RESTORE to version 0 with SQL:
    #         spark.sql(f"RESTORE TABLE delta.`{BRONZE_PRODUCTS}` TO VERSION AS OF 0")
    spark.sql(f"RESTORE TABLE delta.`{BRONZE_PRODUCTS}` TO VERSION AS OF 0")    

    spark.stop()


if __name__ == "__main__":
    main()
