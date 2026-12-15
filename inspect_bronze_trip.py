
from deltalake import DeltaTable
from src.utils.storage import StorageClient
from src.utils.database import DuckDBClient

storage_options = StorageClient().get_storage_options()

dt = DeltaTable(
    "s3://bronze/nyc_taxi",
    storage_options=storage_options
)

with DuckDBClient() as conn:
    files = dt.file_uris()

    result = conn.execute(
        """
        SELECT *
        FROM read_parquet(?, union_by_name=true)
        WHERE VendorID = 2
          AND tpep_pickup_datetime = TIMESTAMP '2026-03-13 17:32:00'
          AND tpep_dropoff_datetime = TIMESTAMP '2026-03-13 17:48:00'
          AND PULocationID = 41
          AND DOLocationID = 74
          AND trip_distance = 1.49
          AND total_amount = 16.96
        """,
        [files]
    ).fetchdf()

print("========== BRONZE SELECTED TRIP ==========")
print(result.to_string(index=False))
print("\nNumber of matching rows:", len(result))
