

import boto3
import pyarrow as pa

from botocore.config import Config
from deltalake import DeltaTable, write_deltalake

# Configuration S3
storage_options = {
    "AWS_ACCESS_KEY_ID": "nyc_taxi_access",
    "AWS_SECRET_ACCESS_KEY": "nyc_taxi_secret",
    "AWS_ENDPOINT_URL": "http://localhost:8333",
    "AWS_REGION": "us-east-1",
    "AWS_S3_ADDRESSING_STYLE": "path",
    "AWS_ALLOW_HTTP": "true",
}

# Client boto3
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

bucket = "bronze-test"
table_uri = f"s3://{bucket}/delta_test"

try:
    print("1. Création du bucket...")

    existing_buckets = [
        b["Name"] for b in s3.list_buckets()["Buckets"]
    ]

    if bucket not in existing_buckets:
        s3.create_bucket(Bucket=bucket)

    print("Bucket créé ou déjà existant : OK")

    print("2. Préparation des données...")

    table = pa.table({
        "id": list(range(1, 10001)),
        "trip_distance": [
            float(i % 20) for i in range(1, 10001)
        ],
        "batch_id": ["test-001"] * 10000
    })

    print("3. Écriture Delta Lake...")

    write_deltalake(
        table_uri,
        table,
        mode="overwrite",
        storage_options=storage_options
    )

    print("4. Lecture Delta Lake...")

    delta_table = DeltaTable(
        table_uri,
        storage_options=storage_options
    )

    result = delta_table.to_pyarrow_table()

    print("Nombre de lignes :", result.num_rows)
    print("Nombre de colonnes :", result.num_columns)
    print("Premières lignes :", result.slice(0, 3).to_pylist())

    print("TEST DELTA LAKE + SEAWEEDFS : OK")

except Exception as e:
    print("ERREUR :", repr(e))
    raise

