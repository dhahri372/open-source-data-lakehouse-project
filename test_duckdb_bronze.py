
from deltalake import DeltaTable
from src.utils.database import DuckDBClient
from src.config import get_config

storage_options = {
    "AWS_ACCESS_KEY_ID": get_config("s3", "access_key"),
    "AWS_SECRET_ACCESS_KEY": get_config("s3", "secret_key"),
    "AWS_ENDPOINT_URL": get_config("s3", "endpoint"),
    "AWS_REGION": get_config("s3", "region"),
    "AWS_S3_ADDRESSING_STYLE": "path",
    "AWS_ALLOW_HTTP": "true",
}

print("1. Ouverture de la table Bronze...")

dt = DeltaTable(
    "s3://bronze/nyc_taxi",
    storage_options=storage_options
)

files = dt.file_uris()

print("Nombre de fichiers Parquet actifs :", len(files))

print("\n2. Connexion à DuckDB...")

with DuckDBClient() as conn:

    files_sql = "[" + ",".join(
        "'" + path.replace("'", "''") + "'"
        for path in files
    ) + "]"

    result = conn.execute(
        f"""
        SELECT
            COUNT(*) AS total,
            MIN(trip_distance) AS min_distance,
            MAX(trip_distance) AS max_distance,
            AVG(total_amount) AS average_amount
        FROM read_parquet(
            {files_sql},
            hive_partitioning = true
        )
        """
    ).fetchone()

    print("\n3. Résultat DuckDB :")
    print("Nombre de lignes :", result[0])
    print("Distance minimale :", result[1])
    print("Distance maximale :", result[2])
    print("Montant moyen :", result[3])

    print("\nTEST DUCKDB + BRONZE : OK")
