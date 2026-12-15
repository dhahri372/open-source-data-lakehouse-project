
"""Demo 3: GDPR erasure with Delta Lake."""

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from src.utils.storage import StorageClient

storage_options = StorageClient().get_storage_options()
table_uri = "s3://bronze/gdpr_demo"

# 1. Create demonstration data
data = pa.table({
    "customer_id": ["C001", "C002", "C003", "C001"],
    "trip_id": ["T001", "T002", "T003", "T004"],
    "total_amount": [20.0, 30.0, 40.0, 25.0]
})

write_deltalake(
    table_uri,
    data,
    mode="overwrite",
    schema_mode="overwrite",
    storage_options=storage_options
)

print("Initial GDPR table created.")

# 2. Save initial version
dt = DeltaTable(table_uri, storage_options=storage_options)
old_version = dt.version()

print("Initial version:", old_version)
print("Initial rows:", dt.to_pyarrow_table().num_rows)

# 3. Delete customer C001
dt.delete("customer_id = 'C001'")

dt = DeltaTable(table_uri, storage_options=storage_options)
delete_version = dt.version()

print("\nLogical deletion completed.")
print("Version after deletion:", delete_version)
print("Remaining rows:", dt.to_pyarrow_table().num_rows)

# 4. Check old version is still readable
old_table = DeltaTable(
    table_uri,
    version=old_version,
    storage_options=storage_options
)

old_data = old_table.to_pyarrow_table()

print("\nOld version still readable:")
print(old_data.to_pandas())

assert old_data.num_rows == 4

# 5. Verify current table
current_data = dt.to_pyarrow_table().to_pandas()

print("\nCurrent table:")
print(current_data)

assert "C001" not in current_data["customer_id"].values

# 6. Physical deletion with VACUUM
# Retention check disabled ONLY for this isolated demo.
# Use zero retention to remove obsolete files immediately.
removed_files = dt.vacuum(
    retention_hours=0,
    enforce_retention_duration=False,
    dry_run=False
)

print("\nVACUUM removed files:")
print(removed_files)

# 7. Verify old version is no longer readable
old_version_unavailable = False

try:
    old_table = DeltaTable(
        table_uri,
        version=old_version,
        storage_options=storage_options
    )

    # Force a physical read, not just metadata loading.
    old_table.to_pyarrow_table()

except Exception as error:
    old_version_unavailable = True
    print("\nOld version unavailable after VACUUM.")
    print(type(error).__name__, error)

if not old_version_unavailable:
    raise RuntimeError(
        "Old version is still readable after VACUUM."
    )