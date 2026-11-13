"""HTTP client: pagination (offset/limit) + retries with backoff."""
from __future__ import annotations

from .config import Settings


def fetch_page(settings: Settings, entity: str, offset: int, limit: int) -> list[dict]:
    """Return one page of the entity.

    TODO:
      - GET f"{settings.api_base_url}/{entity}?offset={offset}&limit={limit}" with a timeout.
      - Retries with exponential backoff on 429/5xx (uses `tenacity`).
      - raise_for_status() to fail fast on non-recoverable 4xx.
    """
    raise NotImplementedError("TODO: implementar fetch_page")


def fetch_all(settings: Settings, entity: str, since: str | None = None) -> list[dict]:
    """Page through ALL pages and return only the records with updatedAt > since.

    TODO:
      - Loop with offset += limit until a page returns < limit records.
      - Si `since` (ISO-8601, p.ej. "2026-11-12T17:00:29Z"), filtra updatedAt > since.
      - Note: the date comparison must be correct (parse or compare ISO strings).
    """
    raise NotImplementedError("TODO: implementar fetch_all")
