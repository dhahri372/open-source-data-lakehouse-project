import pandas as pd
from deltalake import DeltaTable

from src.utils.storage import StorageClient

RUN_ID = "3e187e22-56b5-446b-bcd3-482f89695d7c"

storage_options = StorageClient().get_storage_options()

path = "s3://gold/metadata/lineage_log"

dt = DeltaTable(path, storage_options=storage_options)
df = dt.to_pyarrow_table().to_pandas()

# Garder uniquement les relations de cette exécution
result = df[df["run_id"] == RUN_ID]

print("\n========== GOLD LINEAGE VALIDATION ==========")
print(result.to_string(index=False))

expected_tables = {
    "s3://gold/daily_trip_summary",
    "s3://gold/zone_performance",
    "s3://gold/hourly_demand",
}

assert len(result) == 9, (
    f"Expected 9 lineage records, found {len(result)}"
)

assert set(result["output_table"]) == expected_tables

assert (result["input_table"] == "s3://silver/nyc_taxi").all()

assert (result["input_version"] == 5).all()

for table in expected_tables:
    count = (result["output_table"] == table).sum()
    assert count == 3, f"{table}: expected 3 records, found {count}"

print("\n[OK] 9 lineage records found")
print("[OK] 3 Gold tables referenced")
print("[OK] Silver source version = 5")
print("[OK] 3 batches recorded per Gold table")
print("\nGOLD GOVERNANCE VALIDATION : SUCCESS")