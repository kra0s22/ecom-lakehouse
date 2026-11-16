"""F3 · 01 - Write bronze in Delta (Parquet + _delta_log).

Goal: read raw (NDJSON), type it and write a DELTA table in bronze.
Then re-read it and look at the history (_delta_log).

Run (repo root):
    python spark/jobs/08_write_bronze.py
"""
from __future__ import annotations
from delta.tables import DeltaTable
from _schemas import PRODUCTS_SCHEMA
from _spark import build_spark
import boto3
from botocore.config import Config
from _spark import S3_ACCESS_KEY, S3_ENDPOINT, S3_SECRET_KEY




RAW_PRODUCTS = "s3a://raw/source=escuelajs/entity=products/ingest_date=*/part-*.ndjson"
BRONZE_PRODUCTS = "s3a://bronze/escuelajs/products"


def main() -> None:
    spark = build_spark("f3-write-bronze")
    df = spark.read.schema(PRODUCTS_SCHEMA).json(RAW_PRODUCTS)

    # 1: write df as a DELTA table at BRONZE_PRODUCTS
    #         df.write.format("delta").mode("overwrite").save(BRONZE_PRODUCTS)
    df.write.format("delta").mode("overwrite").save(BRONZE_PRODUCTS)
    # 2: re-read: spark.read.format("delta").load(BRONZE_PRODUCTS) and check the count
    df_bronze = spark.read.format("delta").load(BRONZE_PRODUCTS)
    print(f"Bronze count: {df_bronze.count()}")
    # 3: print the HISTORY with DeltaTable:
    #         from delta.tables import DeltaTable
    #         DeltaTable.forPath(spark, BRONZE_PRODUCTS).history().show(truncate=False)
    DeltaTable.forPath(spark, BRONZE_PRODUCTS).history().show(truncate=False)
    # 4 (optional): list the _delta_log in S3 (boto3) and look at the commit .json files
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        config=Config(s3={"addressing_style": "path"}),
    )


    bucket_name = "bronze"
    prefix = "escuelajs/products/_delta_log/"
    
    response = s3.list_objects_v2(Bucket=bucket_name, Prefix=prefix)
    if "Contents" in response:
        print("Files in _delta_log:")
        for obj in response["Contents"]:
            print(obj["Key"])

    spark.stop()


if __name__ == "__main__":
    main()
