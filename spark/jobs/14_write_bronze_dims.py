"""F3/F4 · Write bronze (Delta) for categories and users.

Run (inside the container):
    docker exec spark bash -lc "cd /opt/jobs && python3 14_write_bronze_dims.py"
"""
from __future__ import annotations

from delta.tables import DeltaTable

from _schemas import CATEGORIES_SCHEMA, USERS_SCHEMA
from _spark import build_spark

ENTITIES = {
    "categories": (CATEGORIES_SCHEMA, "s3a://bronze/escuelajs/categories"),
    "users": (USERS_SCHEMA, "s3a://bronze/escuelajs/users"),
}


def main() -> None:
    spark = build_spark("f4-write-bronze-dims")
    for entity, (schema, bronze_path) in ENTITIES.items():
        raw = f"s3a://raw/source=escuelajs/entity={entity}/ingest_date=*/part-*.ndjson"
        df = spark.read.schema(schema).json(raw)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(bronze_path)
        print(f"{entity}: {df.count()} rows -> {bronze_path}")

    spark.stop()


if __name__ == "__main__":
    main()
