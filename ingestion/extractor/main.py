"""Extractor entrypoint (F1).

S3 path contract:
  raw/source=escuelajs/entity=<entity>/ingest_date=YYYY-MM-DD/part-0000.ndjson
State:
  raw/_control/watermarks.json  ->  {"products": "<ISO8601>", ...}
"""
from __future__ import annotations
from .api_client import fetch_all
from .config import load_settings
from .storage import make_s3_client, write_ndjson
from .state import load_watermarks, save_watermarks
from datetime import datetime, timezone

import argparse

DEFAULT_ENTITIES = ["products", "categories", "users"]
DROP_FIELDS = {"users": ["password"]}


def run(entities: list[str]) -> None:
    """Orchestrate the ingestion for each entity.
      1. load_settings() and make_s3_client().
      2. watermarks = load_watermarks(...).
      3. For each entity:
         - fetch_all(settings, entity, since=watermarks.get(entity))
         - if entity is "users": drop the DROP_FIELDS["users"] field from each record.
         - if there are records: write_ndjson(...) using the contract path.
         - update the watermark with the max(updatedAt) of THIS entity.
      4. save_watermarks(...) ONLY if new data was written (never advance on failure).
    """
    settings = load_settings()
    s3_client = make_s3_client(settings)
    watermarks = load_watermarks(s3_client, settings.s3_bucket)
    wrote_any = False
    for entity in entities:
        records = fetch_all(settings, entity, since=watermarks.get(entity))
        if entity in DROP_FIELDS:
            records = [{k: v for k, v in r.items() if k not in DROP_FIELDS[entity]} for r in records]
        if records:
            ingest_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            key = f"source=escuelajs/entity={entity}/ingest_date={ingest_date}/part-0000.ndjson"
            write_ndjson(s3_client, settings.s3_bucket, key, records)
            watermarks[entity] = max(r["updatedAt"] for r in records)
            wrote_any = True
    if wrote_any:
        save_watermarks(s3_client, settings.s3_bucket, watermarks)



if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Incremental extractor Platzi Fake Store -> raw")
    parser.add_argument("--entities", nargs="+", default=DEFAULT_ENTITIES)
    args = parser.parse_args()
    run(args.entities)
