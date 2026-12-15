
"""Demo 2: Delta Lake MERGE and Time Travel."""

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from src.utils.storage import StorageClient

storage_options = StorageClient().get_storage_options()
table_uri = "s3://bronze/merge_demo"

# 1. Initial data
initial_data = pa.table({
    "trip_id": ["T001", "T002", "T003"],
    "total_amount": [20.0, 30.0, 40.0],
    "trip_distance": [2.0, 3.0, 4.0]
})

write_deltalake(
    table_uri,
    initial_data,
    mode="overwrite",
    schema_mode="overwrite",
    storage_options=storage_options
)

print("Initial table created.")

# 2. Read initial version
dt = DeltaTable(table_uri, storage_options=storage_options)
version_before = dt.version()

before = dt.to_pyarrow_table().to_pandas()
revenue_before = before["total_amount"].sum()

print("\nBefore correction:")
print(before)
print("Total revenue:", revenue_before)
print("Delta version:", version_before)

# 3. Correction source
corrections = pa.table({
    "trip_id": ["T002"],
    "total_amount": [50.0],
    "trip_distance": [3.0]
})

# 4. MERGE correction
dt.merge(
    source=corrections,
    predicate="target.trip_id = source.trip_id",
    source_alias="source",
    target_alias="target"
).when_matched_update(
    updates={
        "total_amount": "source.total_amount",
        "trip_distance": "source.trip_distance"
    }
).execute()

print("\nMERGE correction executed.")

# 5. Read updated version
dt = DeltaTable(table_uri, storage_options=storage_options)
version_after = dt.version()

after = dt.to_pyarrow_table().to_pandas()
revenue_after = after["total_amount"].sum()

print("\nAfter correction:")
print(after)
print("Total revenue:", revenue_after)
print("Delta version:", version_after)

# 6. Time Travel: read previous version
old_table = DeltaTable(
    table_uri,
    version=version_before,
    storage_options=storage_options
)

old_data = old_table.to_pyarrow_table().to_pandas()

print("\nTime Travel - Previous version:")
print(old_data)

# 7. Final verification
assert revenue_before == 90.0
assert revenue_after == 110.0
assert version_after > version_before

old_t002 = old_data.loc[
    old_data["trip_id"] == "T002", "total_amount"
].iloc[0]

new_t002 = after.loc[
    after["trip_id"] == "T002", "total_amount"
].iloc[0]

assert old_t002 == 30.0
assert new_t002 == 50.0

print("\nMERGE + TIME TRAVEL : SUCCESS")
