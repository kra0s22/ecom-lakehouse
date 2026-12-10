"""HTTP client: pagination (offset/limit) + retries with backoff."""
from __future__ import annotations
import requests
from requests.exceptions import ConnectionError, Timeout
from tenacity import retry, wait_exponential, stop_after_attempt, retry_if_exception_type
from .config import Settings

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


def fetch_all(settings, entity, since=None):
    limit = settings.page_size
    offset = 0
    all_records = []
    seen_ids: set = set()                      # <-- new
    while True:
        raw = fetch_page(settings, entity, offset, limit)
        ids = {r.get("id") for r in raw}
        if ids and ids.issubset(seen_ids):     # <-- GUARD: repeated page -> STOP
            break
        seen_ids |= ids
        page = raw
        if since is not None:
            page = [r for r in raw if r.get("updatedAt") and r["updatedAt"] > since]
        all_records.extend(page)
        if len(raw) < limit:
            break
        offset += limit
    return all_records

