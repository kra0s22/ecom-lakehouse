"""NDJSON writes to the S3 store (versitygw)."""
from __future__ import annotations

from .config import Settings


def make_s3_client(settings: Settings):
    """Create the boto3 client pointing at the local S3 in PATH-STYLE.

    TODO:
      - boto3.client("s3", endpoint_url=settings.s3_endpoint,
                     aws_access_key_id=..., aws_secret_access_key=...,
                     region_name=settings.s3_region,
                     config=Config(s3={"addressing_style": "path"}))
    """
    raise NotImplementedError("TODO: implementar make_s3_client")


def write_ndjson(client, bucket: str, key: str, records: list[dict]) -> int:
    """Upload `records` as NDJSON (1 JSON per line, UTF-8) to s3://bucket/key.

    Returns the number of records written.
    put_object(Bucket=..., Key=..., Body=...) with the serialized payload.
    """
    raise NotImplementedError("TODO: implementar write_ndjson")
