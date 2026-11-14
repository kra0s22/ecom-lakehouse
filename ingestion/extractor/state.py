"""Watermark: max(updatedAt) per entity, persisted in S3."""
from __future__ import annotations
from botocore.exceptions import ClientError
import json


WATERMARK_KEY = "_control/watermarks.json"


def load_watermarks(client, bucket: str) -> dict[str, str]:
    """Read s3://<bucket>/_control/watermarks.json.

    returns {} when the object does not exist (ClientError NoSuchKey).
    """
    try:
        response = client.get_object(Bucket=bucket, Key=WATERMARK_KEY)
        content = response["Body"].read().decode("utf-8")
        return json.loads(content)
    except ClientError as e:
        if e.response["Error"]["Code"] == "NoSuchKey":
            return {}
        raise RuntimeError(f"Error reading watermarks from s3://{bucket}/{WATERMARK_KEY}: {e}") from e
    

def save_watermarks(client, bucket: str, watermarks: dict[str, str]) -> None:
    """Write the watermarks dict as JSON to _control/watermarks.json.

    put_object with ContentType application/json.
    """
    client.put_object(
        Bucket=bucket,
        Key=WATERMARK_KEY,
        Body=json.dumps(watermarks),
        ContentType="application/json"
    )
