"""Extractor entrypoint (F1).

S3 path contract:
  raw/source=escuelajs/entity=<entity>/ingest_date=YYYY-MM-DD/part-0000.ndjson
State:
  raw/_control/watermarks.json  ->  {"products": "<ISO8601>", ...}
"""
from __future__ import annotations

import argparse

DEFAULT_ENTITIES = ["products", "categories", "users"]
DROP_FIELDS = {"users": ["password"]}


def run(entities: list[str]) -> None:
    """Orchestrate the ingestion for each entity.

    TODO:
      1. load_settings() and make_s3_client().
      2. watermarks = load_watermarks(...).
      3. For each entity:
         - fetch_all(settings, entity, since=watermarks.get(entity))
         - if entity is "users": drop the DROP_FIELDS["users"] field from each record.
         - if there are records: write_ndjson(...) using the contract path.
         - update the watermark with the max(updatedAt) of THIS entity.
      4. save_watermarks(...) ONLY if new data was written (never advance on failure).
    """
    raise NotImplementedError("TODO: implementar run")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Incremental extractor Platzi Fake Store -> raw")
    parser.add_argument("--entities", nargs="+", default=DEFAULT_ENTITIES)
    args = parser.parse_args()
    run(args.entities)
