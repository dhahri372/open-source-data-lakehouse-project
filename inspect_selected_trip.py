
from deltalake import DeltaTable
from src.utils.storage import StorageClient
from src.utils.database import DuckDBClient

storage_options = StorageClient().get_storage_options()

dt = DeltaTable(
    "s3://silver/nyc_taxi",
    storage_options=storage_options
)

trip_id = "1d47468f4e18963cc5317640c56d40e5"

with DuckDBClient() as conn:
    files = dt.file_uris()

    result = conn.execute(
        """
        SELECT *
        FROM read_parquet(?, union_by_name=true)
        WHERE trip_id = ?
        LIMIT 1
        """,
        [files, trip_id]
    ).fetchdf()

print("========== SELECTED TRIP ==========")
print(result.to_string(index=False))
print("\nNumber of rows:", len(result))
