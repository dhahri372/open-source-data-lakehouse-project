
from deltalake import DeltaTable
from src.utils.governance import GovernanceManager

manager = GovernanceManager()

batches = [
    {
        "batch_id": "yellow_tripdata_2026-01",
        "rows_read": 3724889,
        "rows_valid": 3518037,
        "rows_quarantined": 206852
    },
    {
        "batch_id": "yellow_tripdata_2026-02",
        "rows_read": 3399866,
        "rows_valid": 3211690,
        "rows_quarantined": 188176
    },
    {
        "batch_id": "yellow_tripdata_2026-03",
        "rows_read": 3952451,
        "rows_valid": 3764266,
        "rows_quarantined": 188185
    }
]

run_id = "governance_test_20261215"

for batch in batches:
    manager.log_quality(
        batch_id=batch["batch_id"],
        rows_read=batch["rows_read"],
        rows_valid=batch["rows_valid"],
        rows_quarantined=batch["rows_quarantined"],
        status="success",
        run_id=run_id
    )

print("\nQUALITY LOG : ENTRIES WRITTEN")

dt = DeltaTable(
    manager.quality_path,
    storage_options=manager.storage_options
)

print("Delta version:", dt.version())
print("Total records:", dt.to_pyarrow_table().num_rows)
print("\nQUALITY LOG : SUCCESS")
