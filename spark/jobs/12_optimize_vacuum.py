"""F3 · 05 - OPTIMIZE / VACUUM (compaction and cleanup) in Delta.

Goal: see the "many small files" problem after several MERGEs, compact it with
OPTIMIZE, and release obsolete files with VACUUM.

Run (inside the container):
    docker exec spark bash -lc "cd /opt/jobs && python3 12_optimize_vacuum.py"
"""
from __future__ import annotations

import boto3
from botocore.config import Config

from _spark import S3_ACCESS_KEY, S3_ENDPOINT, S3_SECRET_KEY, build_spark

BRONZE_PRODUCTS = "s3a://bronze/escuelajs/products"


def count_parquet() -> int:
    s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id=S3_ACCESS_KEY,
                      aws_secret_access_key=S3_SECRET_KEY,
                      config=Config(s3={"addressing_style": "path"}))
    objs = s3.list_objects_v2(Bucket="bronze", Prefix="escuelajs/products/").get("Contents", [])
    return sum(1 for o in objs if o["Key"].endswith(".parquet"))


def main() -> None:
    spark = build_spark("f3-optimize")

    spark.sql(f"DESCRIBE DETAIL delta.`{BRONZE_PRODUCTS}`").select("numFiles").show()
    # or: spark.read.format("delta").load(BRONZE_PRODUCTS).inputFiles()

    # 1: print the number of .parquet files BEFORE: print("parquet before:", count_parquet())
    print("parquet before:", count_parquet())
    # 2: compact:
    #         spark.sql(f"OPTIMIZE delta.`{BRONZE_PRODUCTS}`")
    spark.sql(f"OPTIMIZE delta.`{BRONZE_PRODUCTS}`")
    spark.sql(f"DESCRIBE DETAIL delta.`{BRONZE_PRODUCTS}`").select("numFiles").show()
    # or: spark.read.format("delta").load(BRONZE_PRODUCTS).inputFiles()

    # 3: print the number AFTER -> it should be SMALLER (fewer, larger files)
    print("parquet after:", count_parquet())
    # 4 (optional): VACUUM with retention 0 (and retentionDurationCheck off) and observe
    #         spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    #         spark.sql(f"VACUUM delta.`{BRONZE_PRODUCTS}` RETAIN 0 HOURS")
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    spark.sql(f"VACUUM delta.`{BRONZE_PRODUCTS}` RETAIN 0 HOURS")
    print("parquet after vacuum:", count_parquet())
    spark.sql(f"DESCRIBE DETAIL delta.`{BRONZE_PRODUCTS}`").select("numFiles").show()
    # or: spark.read.format("delta").load(BRONZE_PRODUCTS).inputFiles()

    spark.stop()


if __name__ == "__main__":
    main()
