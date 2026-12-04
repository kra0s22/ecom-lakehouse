"""Explicit schemas shared by the Spark jobs (F2+)."""
from __future__ import annotations

from pyspark.sql import types as T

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
        T.StructField("updatedAt", T.StringType(), True),
    ]), True),
    T.StructField("images", T.ArrayType(T.StringType()), True),
    T.StructField("creationAt", T.StringType(), True),
    T.StructField("updatedAt", T.StringType(), True),
])

CATEGORIES_SCHEMA = T.StructType([
    T.StructField("id", T.IntegerType(), True),
    T.StructField("name", T.StringType(), True),
    T.StructField("slug", T.StringType(), True),
    T.StructField("image", T.StringType(), True),
    T.StructField("creationAt", T.StringType(), True),
    T.StructField("updatedAt", T.StringType(), True),
])

USERS_SCHEMA = T.StructType([
    T.StructField("id", T.IntegerType(), True),
    T.StructField("email", T.StringType(), True),
    T.StructField("name", T.StringType(), True),
    T.StructField("role", T.StringType(), True),
    T.StructField("avatar", T.StringType(), True),
    T.StructField("creationAt", T.StringType(), True),
    T.StructField("updatedAt", T.StringType(), True),
])
