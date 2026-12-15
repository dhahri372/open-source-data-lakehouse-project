
from deltalake import DeltaTable
from src.utils.storage import StorageClient

RUN_ID = "fbdfface-0f04-4c86-b9a1-79045337811f"

options = StorageClient().get_storage_options()

quality = DeltaTable(
    "s3://gold/metadata/quality_log",
    storage_options=options
).to_pyarrow_table().to_pylist()

lineage = DeltaTable(
    "s3://gold/metadata/lineage_log",
    storage_options=options
).to_pyarrow_table().to_pylist()

quality_run = [
    row for row in quality
    if row["run_id"] == RUN_ID
]

lineage_run = [
    row for row in lineage
    if row["run_id"] == RUN_ID
]

print("\n========== SILVER GOVERNANCE VALIDATION ==========")

print("\n1. QUALITY LOG")

for row in quality_run:
    print(
        f"[OK] {row['batch_id']} | "
        f"Read={row['rows_read']} | "
        f"Valid={row['rows_valid']} | "
        f"Quarantine={row['rows_quarantined']}"
    )
    assert row["rows_read"] == (
        row["rows_valid"] + row["rows_quarantined"]
    )

print("\n2. LINEAGE LOG")

for row in lineage_run:
    print(
        f"[OK] {row['input_table']} v{row['input_version']} "
        f"-> {row['output_table']} v{row['output_version']}"
    )

assert len(quality_run) == 3, "Expected 3 quality records"
assert len(lineage_run) == 6, "Expected 6 lineage records"

print("\n[OK] 3 quality records")
print("[OK] 6 lineage records")
print("[OK] Same run_id across all records")

print("\n========== GOVERNANCE VALIDATION : SUCCESS ==========")
