
"""Validation des tables Gold avec DuckDB."""

from deltalake import DeltaTable
from src.utils.database import DuckDBClient
from src.utils.storage import StorageClient

GOLD_TABLES = [
    "daily_trip_summary",
    "zone_performance",
    "hourly_demand",
]

storage_options = StorageClient().get_storage_options()

print("\n========== GOLD VALIDATION ==========")

with DuckDBClient() as conn:

    for table_name in GOLD_TABLES:
        print(f"\n--- {table_name} ---")

        table_path = f"s3://gold/{table_name}"

        # Lecture de la table Delta
        delta_table = DeltaTable(
            table_path,
            storage_options=storage_options
        )

        files = delta_table.file_uris()

        if not files:
            print("ERREUR : aucun fichier Parquet trouvé.")
            continue

        files_sql = str(files)

        query = f"""
            SELECT
                _batch_id,
                COUNT(*) AS total_rows
            FROM read_parquet(
                {files_sql},
                hive_partitioning = true
            )
            GROUP BY _batch_id
            ORDER BY _batch_id
        """

        results = conn.sql(query).fetchall()

        for batch_id, total_rows in results:
            print(f"{batch_id} : {total_rows} lignes")

        total = sum(row[1] for row in results)

        print(f"TOTAL : {total} lignes")
        print(f"VERSION DELTA : {delta_table.version()}")

print("\n========== VALIDATION TERMINÉE ==========")
