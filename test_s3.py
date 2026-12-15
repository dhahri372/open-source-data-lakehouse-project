
import boto3
from botocore.config import Config

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:8333",
    aws_access_key_id="nyc_taxi_access",
    aws_secret_access_key="nyc_taxi_secret",
    region_name="us-east-1",
    config=Config(
        signature_version="s3v4",
        s3={"addressing_style": "path"}
    )
)

try:
    response = s3.list_buckets()
    print("Buckets :", response.get("Buckets", []))
    print("Connexion S3 : OK")
except Exception as e:
    print("Erreur S3 :", e)
