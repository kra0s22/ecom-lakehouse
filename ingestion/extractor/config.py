"""Extractor configuration, loaded from environment variables (.env)."""
from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    api_base_url: str
    page_size: int
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_bucket: str
    s3_region: str


def load_settings() -> Settings:
    """Build Settings by reading from os.environ.

    TODO:
      - API_BASE_URL (default "https://api.escuelajs.co/api/v1")
      - PAGE_SIZE    (int, default 20)
      - S3_ENDPOINT  (default "http://localhost:7070")
      - S3_ACCESS_KEY, S3_SECRET_KEY, S3_BUCKET (default "raw"), S3_REGION
      - Raises a clear error when credentials are missing.
    """
    raise NotImplementedError("TODO: implementar load_settings")
