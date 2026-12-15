
from deltalake import DeltaTable
from src.utils.storage import StorageClient

storage_options = StorageClient().get_storage_options()

tables = {
    "BRONZE": "s3://bronze/nyc_taxi",
    "SILVER": "s3://silver/nyc_taxi",
    "GOLD DAILY": "s3://gold/daily_trip_summary",
    "GOLD ZONE": "s3://gold/zone_performance",
    "GOLD HOURLY": "s3://gold/hourly_demand",
}

for name, uri in tables.items():
    print(f"\n========== {name} ==========")

    try:
        dt = DeltaTable(uri, storage_options=storage_options)

        print("Version:", dt.version())
        print("Nombre de lignes:", dt.to_pyarrow_table().num_rows)
        print("Colonnes:", dt.schema().to_arrow().names)

    except Exception as error:
        print("Erreur:", error)
