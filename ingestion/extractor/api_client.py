"""HTTP client: pagination (offset/limit) + retries with backoff + offline fallback."""
from __future__ import annotations
import json
import logging
from pathlib import Path

import requests
from requests.exceptions import ConnectionError, Timeout
from tenacity import retry, wait_exponential, stop_after_attempt, retry_if_exception_type
from .config import Settings

logger = logging.getLogger(__name__)

class TransientError(Exception):
    """Transient error (HTTP 429 or 5xx) that deserves a retry with backoff."""
    pass
@retry(
        wait=wait_exponential(multiplier=1, min=1, max=10),
        stop=stop_after_attempt(5),
        retry=(retry_if_exception_type((TransientError, ConnectionError, Timeout))),
        reraise=True
    )
def fetch_page(settings: Settings, entity: str, offset: int, limit: int) -> list[dict]:
    """Return one page of the entity.
      - GET f"{settings.api_base_url}/{entity}?offset={offset}&limit={limit}" with a timeout.
      - Retries with exponential backoff on 429/5xx (uses `tenacity`).
      - raise_for_status() to fail fast on non-recoverable 4xx.
    """
    
    response = requests.get(
            f"{settings.api_base_url}/{entity}",
            params={"offset": offset, "limit": limit},
            timeout=10
        )
    if response.status_code >= 500 or response.status_code == 429:
        raise TransientError(f"Transient error in fetch_page for {entity}: {response.status_code} {response.text}")
    response.raise_for_status()
    
    return response.json()


def _filter_since(records: list[dict], since: str | None) -> list[dict]:
    """Incremental filter: keep only records with updatedAt > since."""
    if since is None:
        return records
    return [r for r in records if r.get("updatedAt") and r["updatedAt"] > since]


def _fetch_all_from_api(settings, entity, since=None):
    """Page through the API until it is exhausted (with a repeated-page guard)."""
    limit = settings.page_size
    offset = 0
    all_records = []
    seen_ids: set = set()
    while True:
        raw = fetch_page(settings, entity, offset, limit)
        ids = {r.get("id") for r in raw}
        if ids and ids.issubset(seen_ids):     # GUARD: repeated page -> STOP
            break
        seen_ids |= ids
        all_records.extend(_filter_since(raw, since))
        if len(raw) < limit:
            break
        offset += limit
    return all_records


def _load_fixture(settings, entity: str) -> list[dict]:
    """Read the offline snapshot {entity: [records]} and return those of `entity`."""
    path = Path(settings.fixture_path)
    if not path.exists():
        raise FileNotFoundError(f"Offline fixture not found: {path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    return data.get(entity, [])


def fetch_all(settings, entity, since=None):
    """Fetch all records of an entity (paginated).

    If the source is unreachable over the network (DNS / ConnectionError / Timeout)
    or the backoff is exhausted on 5xx, and EXTRACTOR_FALLBACK_ENABLED is on, the
    local snapshot (ingestion/fixtures/*.json) is used so the pipeline keeps running.
    """
    try:
        return _fetch_all_from_api(settings, entity, since)
    except (ConnectionError, Timeout, TransientError) as exc:
        if not settings.fallback_enabled:
            raise
        logger.warning(
            "Source unavailable (%s). Using offline fixture: %s",
            type(exc).__name__,
            settings.fixture_path,
        )
        return _filter_since(_load_fixture(settings, entity), since)

