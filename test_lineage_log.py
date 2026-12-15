
from deltalake import DeltaTable
from src.utils.governance import GovernanceManager

manager = GovernanceManager()
options = manager.storage_options

tables = {
    "bronze": "s3://bronze/nyc_taxi",
    "silver": "s3://silver/nyc_taxi",
    "quarantine": "s3://silver/nyc_taxi_quarantine",
    "daily": "s3://gold/daily_trip_summary",
    "zone": "s3://gold/zone_performance",
    "hourly": "s3://gold/hourly_demand"
}

# Read actual Delta versions
versions = {}

for name, path in tables.items():
    dt = DeltaTable(path, storage_options=options)
    versions[name] = dt.version()
    print(f"{name}: version {versions[name]}")

# Record data lineage
relations = [
    ("bronze", "silver", "BRONZE_TO_SILVER"),
    ("silver", "quarantine", "SILVER_TO_QUARANTINE"),
    ("silver", "daily", "SILVER_TO_GOLD_DAILY"),
    ("silver", "zone", "SILVER_TO_GOLD_ZONE"),
    ("silver", "hourly", "SILVER_TO_GOLD_HOURLY")
]

for source, target, operation in relations:
    manager.log_lineage(
        batch_id="all_batches",
        input_table=tables[source],
        input_version=versions[source],
        output_table=tables[target],
        output_version=versions[target],
        operation=operation,
        run_id="governance_test_20261215"
    )

print("\nLINEAGE ENTRIES WRITTEN")

lineage = DeltaTable(
    manager.lineage_path,
    storage_options=options
)

print("Lineage version:", lineage.version())
print("Total records:", lineage.to_pyarrow_table().num_rows)

print("\nLINEAGE LOG : SUCCESS")
