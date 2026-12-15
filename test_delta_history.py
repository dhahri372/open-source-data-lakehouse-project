
"""Demo 5: Delta Lake transaction history."""

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from src.utils.storage import StorageClient

storage_options = StorageClient().get_storage_options()
table_uri = "s3://bronze/history_demo"

# 1. Create initial table (version 0)
data_v0 = pa.table({
    "trip_id": ["T001", "T002"],
    "total_amount": [20.0, 30.0]
})

write_deltalake(
    table_uri,
    data_v0,
    mode="overwrite",
    storage_options=storage_options
)

print("Version 0 created: initial WRITE")

# 2. Append new data (version 1)
data_v1 = pa.table({
    "trip_id": ["T003"],
    "total_amount": [40.0]
})

write_deltalake(
    table_uri,
    data_v1,
    mode="append",
    storage_options=storage_options
)

print("Version 1 created: APPEND")

# 3. Update data with MERGE (version 2)
dt = DeltaTable(table_uri, storage_options=storage_options)

source = pa.table({
    "trip_id": ["T002"],
    "total_amount": [50.0]
})

(
    dt.merge(
        source=source,
        predicate="target.trip_id = source.trip_id",
        source_alias="source",
        target_alias="target"
    )
    .when_matched_update(
        updates={"total_amount": "source.total_amount"}
    )
    .execute()
)

print("Version 2 created: MERGE")

# 4. Display transaction history
dt = DeltaTable(table_uri, storage_options=storage_options)
history = dt.history()

print("\n========== DELTA TRANSACTION HISTORY ==========")

for transaction in history:
    print("\nVersion:", transaction.get("version"))
    print("Operation:", transaction.get("operation"))
    print("Timestamp:", transaction.get("timestamp"))
    print("Operation parameters:", transaction.get("operationParameters"))
    print("Operation metrics:", transaction.get("operationMetrics"))

print("\nCurrent version:", dt.version())
print("Current rows:", dt.to_pyarrow_table().to_pylist())

assert dt.version() == 2
assert len(history) >= 3

print("\nDELTA TRANSACTION HISTORY : SUCCESS")
