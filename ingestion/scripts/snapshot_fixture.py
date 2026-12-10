"""Offline snapshot of the API -> ingestion/fixtures/escuelajs.json.

Consolidates the entities already present in s3://raw into a single JSON
{entity: [records]}. That file is what the extractor uses as FALLBACK when the
source is unreachable (see EXTRACTOR_FALLBACK_ENABLED in config.py).

Usage:
    # local (from the ingestion folder, with the extractor environment)
    python scripts/snapshot_fixture.py
    # or inside the Airflow container
    docker exec airflow bash -lc 'cd /opt/repo/ingestion && python3 scripts/snapshot_fixture.py'
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

# Allows `import extractor...` even when run from another folder.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from extractor.config import load_settings  # noqa: E402
from extractor.storage import make_s3_client  # noqa: E402

ENTITIES = ["products", "categories", "users"]


def main() -> None:
    settings = load_settings()
    s3 = make_s3_client(settings)

    fixture: dict[str, list[dict]] = {}
    for entity in ENTITIES:
        prefix = f"source=escuelajs/entity={entity}/"
        resp = s3.list_objects_v2(Bucket=settings.s3_bucket, Prefix=prefix)
        records: list[dict] = []
        for obj in resp.get("Contents", []):
            body = s3.get_object(Bucket=settings.s3_bucket, Key=obj["Key"])["Body"].read().decode("utf-8")
            records.extend(json.loads(line) for line in body.splitlines() if line.strip())
        fixture[entity] = records
        print(f"{entity}: {len(records)} records")

    out = Path(settings.fixture_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(fixture, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"Fixture written to {out}")


if __name__ == "__main__":
    main()
