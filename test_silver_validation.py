
from deltalake import DeltaTable

storage_options = {
    "AWS_ACCESS_KEY_ID": "nyc_taxi_access",
    "AWS_SECRET_ACCESS_KEY": "nyc_taxi_secret",
    "AWS_ENDPOINT_URL": "http://localhost:8333",
    "AWS_REGION": "us-east-1",
    "AWS_S3_ADDRESSING_STYLE": "path",
    "AWS_ALLOW_HTTP": "true",
}

tables = {
    "SILVER": "s3://silver/nyc_taxi",
    "QUARANTINE": "s3://silver/nyc_taxi_quarantine",
}

for name, uri in tables.items():
    print(f"\n========== {name} ==========")

    table = DeltaTable(
        uri,
        storage_options=storage_options
    )

    print("Nombre de lignes :", table.count())
    print("Nombre de fichiers :", len(table.file_uris()))

    print("Colonnes :")
    print(table.schema().to_arrow().names)

    print("Historique :")
    for version in table.history():
        print(
            "Version:", version["version"],
            "| Opération:", version["operation"]
        )

print("\nVALIDATION SILVER : OK")
