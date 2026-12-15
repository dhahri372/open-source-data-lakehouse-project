
from deltalake import DeltaTable

storage_options = {
    "AWS_ACCESS_KEY_ID": "nyc_taxi_access",
    "AWS_SECRET_ACCESS_KEY": "nyc_taxi_secret",
    "AWS_ENDPOINT_URL": "http://localhost:8333",
    "AWS_REGION": "us-east-1",
    "AWS_S3_ADDRESSING_STYLE": "path",
    "AWS_ALLOW_HTTP": "true",
}

table = DeltaTable(
    "s3://bronze/nyc_taxi",
    storage_options=storage_options
)

print("Nombre total de lignes :", table.count())

print("\nColonnes :")
print(table.schema().to_arrow().names)

print("\nPartitions :")
print(table.to_pyarrow_table(
    columns=["_batch_id"]
).group_by("_batch_id").aggregate([
    ("_batch_id", "count")
]).to_pylist())

print("\nHistorique Delta :")
for version in table.history():
    print({
        "version": version["version"],
        "operation": version["operation"]
    })
