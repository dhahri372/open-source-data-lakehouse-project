
"""GDPR erasure across Bronze, Silver and Gold using Delta Lake.

All tables are isolated demonstration tables.
The deletion register is preserved after VACUUM.
"""

from datetime import datetime, timezone
from hashlib import sha256

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from src.utils.storage import StorageClient


storage_options = StorageClient().get_storage_options()

# Unique paths for every execution
RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

BRONZE_PATH = f"s3://bronze/gdpr_pipeline_demo_{RUN_ID}"
SILVER_PATH = f"s3://silver/gdpr_pipeline_demo_{RUN_ID}"
GOLD_PATH = f"s3://gold/gdpr_pipeline_demo_{RUN_ID}"
REGISTER_PATH = "s3://bronze/gdpr_deletion_register_demo"

CUSTOMER_ID = "C001"


def create_demo_tables():
    """Create fictitious data in the three isolated layers."""

    bronze = pa.table({
        "customer_id": ["C001", "C002", "C003", "C001"],
        "trip_id": ["T001", "T002", "T003", "T004"],
        "total_amount": [20.0, 30.0, 40.0, 25.0]
    })

    silver = pa.table({
        "customer_id": ["C001", "C002", "C003", "C001"],
        "trip_id": ["T001", "T002", "T003", "T004"],
        "total_amount": [20.0, 30.0, 40.0, 25.0],
        "quality_status": ["valid", "valid", "valid", "valid"]
    })

    # Gold contains customer-level aggregated indicators.
    gold = pa.table({
        "customer_id": ["C001", "C002", "C003"],
        "total_trips": [2, 1, 1],
        "total_revenue": [45.0, 30.0, 40.0]
    })

    for path, table in [
        (BRONZE_PATH, bronze),
        (SILVER_PATH, silver),
        (GOLD_PATH, gold)
    ]:
        write_deltalake(
            path,
            table,
            mode="overwrite",
            storage_options=storage_options
        )

    print("Bronze, Silver and Gold demo tables created.")


def create_deletion_register(records):
    """Append audit records to an independent Delta table."""

    table = pa.Table.from_pylist(records)

    try:
        DeltaTable(
            REGISTER_PATH,
            storage_options=storage_options
        )

        write_deltalake(
            REGISTER_PATH,
            table,
            mode="append",
            storage_options=storage_options
        )

    except Exception:
        write_deltalake(
            REGISTER_PATH,
            table,
            mode="overwrite",
            storage_options=storage_options
        )


def verify_old_version_unavailable(path, old_version):
    """Check that VACUUM physically removed obsolete files."""

    try:
        old_table = DeltaTable(
            path,
            version=old_version,
            storage_options=storage_options
        )

        old_table.to_pyarrow_table()

    except Exception as error:
        print("Old version is no longer readable:", path)
        print(type(error).__name__)
        return True

    return False


def main():
    print("\n========== 1. CREATE DEMO TABLES ==========")

    create_demo_tables()

    tables = {
        "bronze": BRONZE_PATH,
        "silver": SILVER_PATH,
        "gold": GOLD_PATH
    }

    print("\n========== 2. LOGICAL DELETION ==========")

    audit_records = []
    old_versions = {}

    for layer, path in tables.items():
        dt = DeltaTable(
            path,
            storage_options=storage_options
        )

        old_version = dt.version()
        old_versions[layer] = old_version

        before = dt.to_pyarrow_table().num_rows

        result = dt.delete(
            f"customer_id = '{CUSTOMER_ID}'"
        )

        updated = DeltaTable(
            path,
            storage_options=storage_options
        )

        after = updated.to_pyarrow_table().num_rows
        new_version = updated.version()

        deleted = before - after

        print(f"\nLayer: {layer.upper()}")
        print("Rows before:", before)
        print("Rows deleted:", deleted)
        print("Rows after:", after)
        print("Version before:", old_version)
        print("Version after:", new_version)
        print("Delta delete metrics:", result)

        assert deleted > 0
        assert new_version > old_version

        # A pseudonymous reference is used in this demo register.
        # For real systems, use a controlled keyed HMAC strategy.
        subject_reference = sha256(
            CUSTOMER_ID.encode("utf-8")
        ).hexdigest()

        audit_records.append({
            "run_id": RUN_ID,
            "subject_reference": subject_reference,
            "layer": layer,
            "table_path": path,
            "rows_deleted": deleted,
            "version_before": old_version,
            "version_after": new_version,
            "deleted_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "operation": "GDPR_LOGICAL_DELETE"
        })

    print("\n========== 3. VERIFY LOGICAL DELETION ==========")

    for layer, path in tables.items():
        dt = DeltaTable(
            path,
            storage_options=storage_options
        )

        current = dt.to_pyarrow_table().to_pandas()

        assert CUSTOMER_ID not in current["customer_id"].values

        print(f"{layer.upper()}: C001 absent from current version.")

    print("\n========== 4. WRITE DELETION REGISTER ==========")

    create_deletion_register(audit_records)

    register = DeltaTable(
        REGISTER_PATH,
        storage_options=storage_options
    )

    register_data = register.to_pyarrow_table().to_pandas()

    print(register_data.to_string(index=False))

    assert len(register_data) >= 3

    print("\nDeletion register successfully preserved.")

    print("\n========== 5. TIME TRAVEL BEFORE VACUUM ==========")

    for layer, path in tables.items():
        old_table = DeltaTable(
            path,
            version=old_versions[layer],
            storage_options=storage_options
        )

        old_data = old_table.to_pyarrow_table().to_pandas()

        assert CUSTOMER_ID in old_data["customer_id"].values

        print(
            f"{layer.upper()}: old version {old_versions[layer]} "
            "still contains C001."
        )

    print("\n========== 6. PHYSICAL DELETION WITH VACUUM ==========")

    for layer, path in tables.items():
        dt = DeltaTable(
            path,
            storage_options=storage_options
        )

        removed_files = dt.vacuum(
            retention_hours=0,
            enforce_retention_duration=False,
            dry_run=False
        )

        print(f"\n{layer.upper()} removed files:")
        print(removed_files)

    print("\n========== 7. VERIFY OLD VERSIONS ==========")

    for layer, path in tables.items():
        success = verify_old_version_unavailable(
            path,
            old_versions[layer]
        )

        if not success:
            raise RuntimeError(
                f"Old {layer} version is still readable after VACUUM."
            )

    print("\n========== 8. VERIFY AUDIT REGISTER ==========")

    register_after = DeltaTable(
        REGISTER_PATH,
        storage_options=storage_options
    ).to_pyarrow_table().to_pandas()

    assert len(register_after) >= 3

    print("Deletion register still exists.")
    print("Audit records:", len(register_after))

    print("\nGDPR BRONZE + SILVER + GOLD + AUDIT + VACUUM : SUCCESS")
    print("All demonstration tables are isolated.")
    print("Production tables were not modified.")


if __name__ == "__main__":
    main()

