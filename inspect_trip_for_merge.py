
from deltalake import DeltaTable
from src.utils.storage import StorageClient

storage_options = StorageClient().get_storage_options()

dt = DeltaTable(
    "s3://silver/nyc_taxi",
    storage_options=storage_options
)

data = dt.to_pyarrow_table(
    columns=[
        "trip_id",
        "total_amount",
        "fare_amount",
        "trip_distance",
        "pickup_date",
        "_batch_id"
    ]
).slice(0, 10).to_pandas()

print("========== EXAMPLE SILVER TRIPS ==========")
print(data.to_string(index=False))
