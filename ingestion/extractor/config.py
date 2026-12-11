"""Extractor configuration, loaded from environment variables (.env)."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

# Offline snapshot of the API (fallback when the source is unreachable over the network).
_DEFAULT_FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "escuelajs.json"


@dataclass(frozen=True)
class Settings:
    api_base_url: str
    page_size: int
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_bucket: str
    s3_region: str
    fallback_enabled: bool
    fixture_path: str


def load_settings() -> Settings:
    """Build Settings by reading from os.environ.
      - API_BASE_URL (default "https://api.escuelajs.co/api/v1")
      - PAGE_SIZE    (int, default 20)
      - S3_ENDPOINT  (default "http://localhost:7070")
      - S3_ACCESS_KEY, S3_SECRET_KEY, S3_BUCKET (default "raw"), S3_REGION
      - Raises a clear error when credentials are missing.
    """
    api_base_url = os.environ.get("API_BASE_URL", "https://api.escuelajs.co/api/v1")
    try:
        page_size = int(os.environ.get("PAGE_SIZE", "20"))
    except ValueError as e:
        raise ValueError("PAGE_SIZE must be an integer.") from e

    
    s3_endpoint = os.environ.get("S3_ENDPOINT", "http://localhost:7070")
    s3_access_key = os.environ.get("S3_ACCESS_KEY")
    s3_secret_key = os.environ.get("S3_SECRET_KEY")
    s3_bucket = os.environ.get("S3_BUCKET", "raw")
    s3_region = os.environ.get("S3_REGION", "us-east-1")

    # Offline fallback: if the API is unreachable (DNS/network/5xx), use the local snapshot.
    fallback_enabled = os.environ.get("EXTRACTOR_FALLBACK_ENABLED", "true").strip().lower() in {
        "1", "true", "yes", "on"
    }
    fixture_path = os.environ.get("EXTRACTOR_FIXTURE", str(_DEFAULT_FIXTURE))

    if s3_access_key is None or s3_secret_key is None:
        raise ValueError("S3_ACCESS_KEY and S3_SECRET_KEY must be set in the environment.")
    
    return Settings(
        api_base_url=api_base_url,
        page_size=page_size,
        s3_endpoint=s3_endpoint,
        s3_access_key=s3_access_key,
        s3_secret_key=s3_secret_key,
        s3_bucket=s3_bucket,
        s3_region=s3_region,
        fallback_enabled=fallback_enabled,
        fixture_path=fixture_path,
    )
