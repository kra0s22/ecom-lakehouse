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
_DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.2.0"
_PACKAGES = f"{_S3A_PACKAGES},{_DELTA_PACKAGE}"

# Kafka connector for Structured Streaming (F7). Added via extra_packages.
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:7070")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "ecom")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "change_me_s3")

# Locally (e.g. Docker Desktop with a VM capped at ~2 GB) Spark asks for more
# than there is and the JVM dies with OOM. We cap it so it fits.
SPARK_DRIVER_MEMORY = os.environ.get("SPARK_DRIVER_MEMORY", "1g")
SPARK_SHUFFLE_PARTITIONS = os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8")

RAW_BUCKET = "raw"


def build_spark(app_name: str = "ecom-lakehouse", extra_packages: str = "") -> SparkSession:
    # Windows: Hadoop needs winutils.exe + hadoop.dll (native). Not needed on Linux/CI.
    java_opts = ""
    if _HADOOP_DIR.exists():
        _bin = str(_HADOOP_DIR / "bin")
        os.environ.setdefault("HADOOP_HOME", str(_HADOOP_DIR))
        # hadoop.dll must be on the PATH / java.library.path of the JVM (NativeIO.Windows.access0)
        os.environ["PATH"] = _bin + os.pathsep + os.environ.get("PATH", "")
        # JAVA_TOOL_OPTIONS is read by EVERY JVM -> guarantees java.library.path (hadoop.dll)
        os.environ["JAVA_TOOL_OPTIONS"] = (
            os.environ.get("JAVA_TOOL_OPTIONS", "") + f" -Djava.library.path={_bin}"
        ).strip()
        java_opts = f"-Djava.library.path={_bin}"

    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars.packages", f"{_PACKAGES},{extra_packages}" if extra_packages else _PACKAGES)
        .config("spark.driver.extraJavaOptions", java_opts)
        .config("spark.executor.extraJavaOptions", java_opts)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", SPARK_SHUFFLE_PARTITIONS)
        .config("spark.memory.fraction", "0.6")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # versitygw (POSIX) does not bulk-delete "directory objects" -> use individual deletes
        .config("spark.hadoop.fs.s3a.multiobjectdelete.enable", "false")
        .getOrCreate()
    )
