"""Common Spark utilities for the project jobs (F2+).

Centralizes:
  - The SparkSession configuration (S3A pointing at the local versitygw store).
  - The Windows HADOOP_HOME (winutils), when present.

Usage from a job:
    from _spark import build_spark
    spark = build_spark("my-app")
"""
from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

_HADOOP_DIR = Path(__file__).resolve().parents[1] / "hadoop"  # spark/hadoop
_S3A_PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:7070")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "ecom")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "change_me_s3")

RAW_BUCKET = "raw"


def build_spark(app_name: str = "ecom-lakehouse") -> SparkSession:
    # Windows: Hadoop necesita winutils + HADOOP_HOME. En Linux/CI no hace falta.
    if _HADOOP_DIR.exists():
        os.environ.setdefault("HADOOP_HOME", str(_HADOOP_DIR))

    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars.packages", _S3A_PACKAGES)
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
