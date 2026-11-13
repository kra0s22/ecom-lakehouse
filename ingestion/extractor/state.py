"""Watermark: max(updatedAt) per entity, persisted in S3."""
from __future__ import annotations

WATERMARK_KEY = "_control/watermarks.json"


def load_watermarks(client, bucket: str) -> dict[str, str]:
    """Read s3://<bucket>/_control/watermarks.json.

    Returns {} when the object does not exist (ClientError NoSuchKey).
    """
    raise NotImplementedError("TODO: implementar load_watermarks")


def save_watermarks(client, bucket: str, watermarks: dict[str, str]) -> None:
    """Write the watermarks dict as JSON to _control/watermarks.json.

    put_object with ContentType application/json.
    """
    raise NotImplementedError("TODO: implementar save_watermarks")
