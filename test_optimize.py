
"""Demo 6: Delta Lake OPTIMIZE - Compact and Z-Order."""

import time
import pyarrow as pa
from src.utils.database import DuckDBClient
from src.utils.database import DuckDBClient

from deltalake import DeltaTable, write_deltalake
from src.utils.storage import StorageClient

storage_options = StorageClient().get_storage_options()
table_uri = "s3://bronze/optimize_demo"

# 1. Create a table with several small files
print("1. Creating small files...")

for batch in range(5):
    data = pa.table({
        "trip_id": [f"T{i}" for i in range(batch * 100, (batch + 1) * 100)],
        "trip_distance": [float(i % 50) for i in range(batch * 100, (batch + 1) * 100)],
        "total_amount": [float(10 + i % 100) for i in range(batch * 100, (batch + 1) * 100)]
    })

    write_deltalake(
        table_uri,
        data,
        mode="overwrite" if batch == 0 else "append",
        storage_options=storage_options
    )

print("5 batches written.")

# 2. Count files before optimization
dt = DeltaTable(table_uri, storage_options=storage_options)

files_before = len(dt.file_uris())
print("\nFiles before optimization:", files_before)


# 3. Measure query time before optimization
with DuckDBClient() as conn:

    files = dt.file_uris()

    start = time.perf_counter()

    result_before = conn.execute(
        "SELECT COUNT(*), AVG(total_amount) "
        "FROM read_parquet(?, union_by_name=true) "
        "WHERE trip_distance > 25",
        [files]
    ).fetchone()

    time_before = time.perf_counter() - start

    print("Query result before:", result_before)
    print("Query time before:", round(time_before, 6), "seconds")

    # 4. Compact small files
    print("\n2. Running COMPACT...")
    dt.optimize.compact()

    dt = DeltaTable(table_uri, storage_options=storage_options)
    files_after_compact = len(dt.file_uris())
    print("Files after compact:", files_after_compact)

    # 5. Apply Z-Order
    print("\n3. Running Z-ORDER...")
    dt.optimize.z_order(["trip_distance"])

    dt = DeltaTable(table_uri, storage_options=storage_options)
    files_after_zorder = len(dt.file_uris())
    print("Files after Z-Order:", files_after_zorder)

    # 6. Measure query time after optimization
    files = dt.file_uris()

    start = time.perf_counter()

    result_after = conn.execute(
        "SELECT COUNT(*), AVG(total_amount) "
        "FROM read_parquet(?, union_by_name=true) "
        "WHERE trip_distance > 25",
        [files]
    ).fetchone()

    time_after = time.perf_counter() - start

    print("Query result after:", result_after)
    print("Query time after:", round(time_after, 6), "seconds")

    # 7. Verify data consistency
    assert result_before == result_after, "Data changed after optimization!"

    print("\n========== OPTIMIZATION SUMMARY ==========")
    print("Files before:", files_before)
    print("Files after compact:", files_after_compact)
    print("Files after Z-Order:", files_after_zorder)
    print("Query time before:", round(time_before, 6), "seconds")
    print("Query time after:", round(time_after, 6), "seconds")

    print("\nOPTIMIZE + Z-ORDER : SUCCESS")
