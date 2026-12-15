
"""Demo 4: Delta CHECK constraint and atomicity."""

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from src.utils.storage import StorageClient

storage_options = StorageClient().get_storage_options()
table_uri = "s3://bronze/check_constraint_demo"

# 1. Create initial valid table
initial_data = pa.table({
    "trip_id": ["T001", "T002", "T003"],
    "total_amount": [20.0, 30.0, 40.0]
})

write_deltalake(
    table_uri,
    initial_data,
    mode="overwrite",
    schema_mode="overwrite",
    storage_options=storage_options
)

print("Initial table created.")

# 2. Add CHECK constraint
dt = DeltaTable(table_uri, storage_options=storage_options)

dt.alter.add_constraint({
    "valid_total_amount": "total_amount >= 0"
})

print("CHECK constraint added: total_amount >= 0")

# 3. Save table state before invalid write
dt = DeltaTable(table_uri, storage_options=storage_options)
version_before = dt.version()
rows_before = dt.to_pyarrow_table().num_rows

print("\nVersion before invalid write:", version_before)
print("Rows before invalid write:", rows_before)

# 4. Try to insert invalid data
invalid_data = pa.table({
    "trip_id": ["T004"],
    "total_amount": [-100.0]
})

write_rejected = False

try:
    write_deltalake(
        table_uri,
        invalid_data,
        mode="append",
        storage_options=storage_options
    )
except Exception as error:
    write_rejected = True
    print("\nInvalid write correctly rejected.")
    print(type(error).__name__, error)

# 5. Verify atomicity
dt = DeltaTable(table_uri, storage_options=storage_options)

version_after = dt.version()
final_data = dt.to_pyarrow_table().to_pandas()

print("\nFinal table:")
print(final_data)

print("\nVersion after invalid write:", version_after)
print("Final row count:", len(final_data))

assert write_rejected, "Invalid write was not rejected!"
assert version_after == version_before, "Delta version changed!"
assert len(final_data) == rows_before, "Table rows changed!"
assert -100.0 not in final_data["total_amount"].values

print("\nCHECK CONSTRAINT + ATOMICITY : SUCCESS")
