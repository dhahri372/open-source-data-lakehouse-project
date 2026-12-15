
"""S3-compatible storage utilities for SeaweedFS."""

import boto3
import json
from typing import Any, Dict
from botocore.config import Config as BotoConfig

from src.config import get_config
from src.utils.logger import get_logger

logger = get_logger(__name__)


class StorageClient:
    """S3-compatible storage client using SeaweedFS."""

    def __init__(self):
        self.endpoint_url = get_config("s3", "endpoint")
        self.access_key = get_config("s3", "access_key")
        self.secret_key = get_config("s3", "secret_key")
        self.region = get_config("s3", "region", default="us-east-1")

        self.client = boto3.client(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
            region_name=self.region,
            config=BotoConfig(
                s3={"addressing_style": "path"},
                signature_version="s3v4"
            )
        )

    def create_bucket(self, bucket: str) -> None:
        """Create bucket if it does not exist."""
        try:
            self.client.head_bucket(Bucket=bucket)
            logger.info(f"Bucket already exists: {bucket}")
        except Exception:
            self.client.create_bucket(Bucket=bucket)
            logger.info(f"Bucket created: {bucket}")

    def upload_json(self, bucket: str, key: str, data: Any) -> None:
        """Upload JSON data to S3."""
        try:
            self.client.put_object(
                Bucket=bucket,
                Key=key,
                Body=json.dumps(data, default=str).encode("utf-8"),
                ContentType="application/json"
            )
            logger.info(f"Uploaded to s3://{bucket}/{key}")
        except Exception as e:
            logger.error(f"Failed to upload JSON: {e}")
            raise

    def upload_parquet(self, bucket: str, key: str, data: bytes) -> None:
        """Upload Parquet data to S3."""
        try:
            self.client.put_object(
                Bucket=bucket,
                Key=key,
                Body=data,
                ContentType="application/octet-stream"
            )
            logger.info(f"Uploaded to s3://{bucket}/{key}")
        except Exception as e:
            logger.error(f"Failed to upload Parquet: {e}")
            raise

    def object_exists(self, bucket: str, key: str) -> bool:
        """Check whether an object exists in S3."""
        try:
            self.client.head_object(Bucket=bucket, Key=key)
            return True
        except self.client.exceptions.NoSuchKey:
            return False
        except Exception as e:
            logger.error(f"Error checking object existence: {e}")
            raise

    def get_storage_options(self) -> Dict[str, str]:
        """Get storage options for Delta Lake."""
        return {
            "AWS_ACCESS_KEY_ID": self.access_key,
            "AWS_SECRET_ACCESS_KEY": self.secret_key,
            "AWS_ENDPOINT_URL": self.endpoint_url,
            "AWS_REGION": self.region,
            "AWS_S3_ADDRESSING_STYLE": "path",
            "AWS_ALLOW_HTTP": "true",
            "AWS_S3_ALLOW_UNSAFE_RENAME": "true"
        }

