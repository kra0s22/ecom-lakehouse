"""NDJSON writes to the S3 store (versitygw)."""
from __future__ import annotations
from botocore.config import Config
from botocore.exceptions import ClientError
import boto3
import json
from .config import Settings


def make_s3_client(settings: Settings):
    """Create the boto3 client pointing at the local S3 in PATH-STYLE.

    TODO:
      - boto3.client("s3", endpoint_url=settings.s3_endpoint,
                     aws_access_key_id=..., aws_secret_access_key=...,
                     region_name=settings.s3_region,
                     config=Config(s3={"addressing_style": "path"}))
    """ 
    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        region_name=settings.s3_region,
        config=Config(s3={"addressing_style": "path"}))
    

        
    


def write_ndjson(client, bucket: str, key: str, records: list[dict]) -> int:
    """Upload `records` as NDJSON (1 JSON per line, UTF-8) to s3://bucket/key.

    Returns the number of records written.
    put_object(Bucket=..., Key=..., Body=...) with the serialized payload.
    """
    try:
        client.put_object(
            Bucket=bucket,
            Key=key,
            Body="\n".join([json.dumps(record, ensure_ascii=False) for record in records]).encode("utf-8")
        )
    except ClientError as e:
        raise RuntimeError(f"Error uploading NDJSON to s3://{bucket}/{key}: {e}") from e
    return len(records)