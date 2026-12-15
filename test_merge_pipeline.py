
"""End-to-end MERGE: Bronze -> Silver -> Gold + Time Travel.

All tables are isolated. Production tables are never modified.
The correction from 16.96 to 26.96 is simulated.
"""

from datetime import datetime, timezone

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from src.utils.storage import StorageClient
from src.utils.database import DuckDBClient
from src.processors.silver_processor import SilverProcessor
from src.processors.gold_processor import GoldProcessor


# Original production record selected for this demonstration
OLD_TOTAL = 16.96
NEW_TOTAL = 26.96
BATCH_ID = "yellow_tripdata_2026-03"

PICKUP = "2026-03-13 17:32:00"
DROPOFF = "2026-03-13 17:48:00"

# Unique paths prevent conflicts when the script is executed again.
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

BRONZE_DEMO = f"s3://bronze/merge_pipeline_demo_{RUN_ID}"
SILVER_DEMO = f"s3://silver/merge_pipeline_demo_{RUN_ID}"
GOLD_PREFIX = f"merge_pipeline_demo_{RUN_ID}"


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def write_partition(path, table, batch_id, storage_options):
    """Create or replace one batch partition in a Delta table."""

    predicate = f"_batch_id = {sql_string(batch_id)}"

    try:
        DeltaTable(path, storage_options=storage_options)
        exists = True
    except Exception as error:
        if "not a Delta table" not in str(error).lower() and \
           "not found" not in str(error).lower():
            # A missing table can be reported with different exceptions
            # by storage backends. Confirm by attempting creation below.
            exists = False
        else:
            exists = False

    if exists:
        write_deltalake(
            path,
            table,
            mode="overwrite",
            predicate=predicate,
            schema_mode="merge",
            storage_options=storage_options
        )
    else:
        write_deltalake(
            path,
            table,
            mode="append",
            partition_by=["_batch_id"],
            storage_options=storage_options
        )


def revenue_from_gold(path, storage_options):
    dt = DeltaTable(path, storage_options=storage_options)
    table = dt.to_pyarrow_table()
    return float(table.column("total_revenue")[0].as_py())


def main():
    storage_options = StorageClient().get_storage_options()

    print("\n========== 1. READ ORIGINAL BRONZE RECORD ==========")

    production_bronze = DeltaTable(
        "s3://bronze/nyc_taxi",
        storage_options=storage_options
    )

    production_files = production_bronze.file_uris()

    files_sql = "[" + ", ".join(
        sql_string(path) for path in production_files
    ) + "]"

    source_query = f"""
        SELECT *
        FROM read_parquet(
            {files_sql},
            hive_partitioning = true
        )
        WHERE _batch_id = {sql_string(BATCH_ID)}
          AND VendorID = 2
          AND CAST(tpep_pickup_datetime AS TIMESTAMP)
              = TIMESTAMP '{PICKUP}'
          AND CAST(tpep_dropoff_datetime AS TIMESTAMP)
              = TIMESTAMP '{DROPOFF}'
          AND PULocationID = 41
          AND DOLocationID = 74
          AND trip_distance = 1.49
          AND total_amount = {OLD_TOTAL}
        LIMIT 1
    """

    with DuckDBClient() as conn:
        original = conn.execute(source_query).to_arrow_table()

    if original.num_rows != 1:
        raise RuntimeError(
            f"Expected exactly one source row, found {original.num_rows}"
        )

    print("Original record found:", original.num_rows)
    print("Original total_amount:", OLD_TOTAL)

    print("\n========== 2. CREATE ISOLATED BRONZE ==========")

    write_deltalake(
        BRONZE_DEMO,
        original,
        mode="overwrite",
        partition_by=["_batch_id"],
        storage_options=storage_options
    )

    bronze = DeltaTable(
        BRONZE_DEMO,
        storage_options=storage_options
    )

    bronze_version_before = bronze.version()

    print("Bronze demo created:", BRONZE_DEMO)
    print("Bronze version before:", bronze_version_before)

    print("\n========== 3. INITIAL SILVER AND GOLD ==========")

    silver_processor = SilverProcessor()
    gold_processor = GoldProcessor()

    def calculate_silver():
        demo_bronze = DeltaTable(
            BRONZE_DEMO,
            storage_options=storage_options
        )

        demo_files = demo_bronze.file_uris()

        silver_sql = silver_processor._build_sql(
            demo_files,
            BATCH_ID
        )

        with DuckDBClient() as conn:
            result = conn.execute(
                f"SELECT * FROM ({silver_sql}) AS silver_result "
                "WHERE _quality_errors = ''"
            ).to_arrow_table()

        if result.num_rows != 1:
            raise RuntimeError(
                f"Expected one valid Silver row, found {result.num_rows}"
            )

        return result

    def calculate_gold():
        demo_silver = DeltaTable(
            SILVER_DEMO,
            storage_options=storage_options
        )

        silver_files = demo_silver.file_uris()

        with DuckDBClient() as conn:
            return gold_processor._build_aggregations(
                conn,
                silver_files,
                BATCH_ID
            )

    def save_gold(aggregations):
        results = {}

        for table_name, arrow_table in aggregations.items():
            path = f"s3://gold/{GOLD_PREFIX}_{table_name}"

            write_partition(
                path,
                arrow_table,
                BATCH_ID,
                storage_options
            )

            results[table_name] = path

        return results

    silver_before = calculate_silver()

    write_deltalake(
        SILVER_DEMO,
        silver_before,
        mode="overwrite",
        partition_by=["_batch_id"],
        storage_options=storage_options
    )

    gold_before = calculate_gold()
    gold_paths = save_gold(gold_before)

    daily_path = gold_paths["daily_trip_summary"]
    revenue_before = revenue_from_gold(
        daily_path,
        storage_options
    )

    silver_version_before = DeltaTable(
        SILVER_DEMO,
        storage_options=storage_options
    ).version()

    gold_version_before = DeltaTable(
        daily_path,
        storage_options=storage_options
    ).version()

    print("Silver original amount:", OLD_TOTAL)
    print("Gold original daily revenue:", revenue_before)

    print("\n========== 4. MERGE CORRECTION IN BRONZE ==========")

    source_columns = [
        "VendorID",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "trip_distance",
        "total_amount"
    ]

    merge_source = original.select(source_columns)

    amount_index = merge_source.schema.get_field_index(
        "total_amount"
    )

    merge_source = merge_source.set_column(
        amount_index,
        "total_amount",
        pa.array(
            [NEW_TOTAL],
            type=merge_source.schema.field("total_amount").type
        )
    )

    predicate = f"""
        target.VendorID = source.VendorID
        AND target.tpep_pickup_datetime = source.tpep_pickup_datetime
        AND target.tpep_dropoff_datetime = source.tpep_dropoff_datetime
        AND target.PULocationID = source.PULocationID
        AND target.DOLocationID = source.DOLocationID
        AND target.trip_distance = source.trip_distance
    """

    bronze = DeltaTable(
        BRONZE_DEMO,
        storage_options=storage_options
    )

    merge_result = (
        bronze.merge(
            merge_source,
            predicate,
            source_alias="source",
            target_alias="target"
        )
        .when_matched_update({
            "total_amount": "source.total_amount"
        })
        .execute()
    )

    bronze = DeltaTable(
        BRONZE_DEMO,
        storage_options=storage_options
    )

    print("MERGE result:", merge_result)
    print("Bronze version after:", bronze.version())

    print("\n========== 5. RECALCULATE SILVER ==========")

    silver_after = calculate_silver()

    write_partition(
        SILVER_DEMO,
        silver_after,
        BATCH_ID,
        storage_options
    )

    print("New Silver total_amount:", NEW_TOTAL)
    print("New Silver trip_id:", silver_after.column("trip_id")[0].as_py())

    print("\n========== 6. RECALCULATE GOLD ==========")

    gold_after = calculate_gold()
    save_gold(gold_after)

    revenue_after = revenue_from_gold(
        daily_path,
        storage_options
    )

    print("Gold revenue before:", revenue_before)
    print("Gold revenue after:", revenue_after)
    print("Revenue difference:", revenue_after - revenue_before)

    print("\n========== 7. TIME TRAVEL ==========")

    old_bronze = DeltaTable(
        BRONZE_DEMO,
        version=bronze_version_before,
        storage_options=storage_options
    )

    old_bronze_table = old_bronze.to_pyarrow_table()

    print(
        "Bronze old amount:",
        old_bronze_table.column("total_amount")[0].as_py()
    )

    old_silver = DeltaTable(
        SILVER_DEMO,
        version=silver_version_before,
        storage_options=storage_options
    )

    old_silver_table = old_silver.to_pyarrow_table()

    print(
        "Silver old amount:",
        old_silver_table.column("total_value")[0].as_py()
    )

    old_gold = DeltaTable(
        daily_path,
        version=gold_version_before,
        storage_options=storage_options
    )

    old_gold_table = old_gold.to_pyarrow_table()

    print(
        "Gold old daily revenue:",
        old_gold_table.column("total_revenue")[0].as_py()
    )

    print("\n========== 8. FINAL VALIDATION ==========")

    assert bronze.version() > bronze_version_before
    assert DeltaTable(
        SILVER_DEMO,
        storage_options=storage_options
    ).version() > silver_version_before

    assert revenue_after > revenue_before
    assert abs(revenue_after - revenue_before - 10.0) < 0.01

    assert old_bronze_table.column(
        "total_amount"
    )[0].as_py() == OLD_TOTAL

    assert old_silver_table.column(
        "total_value"
    )[0].as_py() == OLD_TOTAL

    print("MERGE + BRONZE + SILVER + GOLD + TIME TRAVEL : SUCCESS")
    print("Production tables were not modified.")
    print("Demo Bronze:", BRONZE_DEMO)
    print("Demo Silver:", SILVER_DEMO)
    print("Demo Gold:", GOLD_PREFIX)


if __name__ == "__main__":
    main()
