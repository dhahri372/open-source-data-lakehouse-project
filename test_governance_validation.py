
from deltalake import DeltaTable

from src.utils.governance import GovernanceManager

from src.utils.storage import StorageClient

storage_options = StorageClient().get_storage_options()

TABLES = {
    "bronze": "s3://bronze/nyc_taxi",
    "silver": "s3://silver/nyc_taxi",
    "quarantine": "s3://silver/nyc_taxi_quarantine",
    "daily": "s3://gold/daily_trip_summary",
    "zone": "s3://gold/zone_performance",
    "hourly": "s3://gold/hourly_demand",
}

def get_count(path):
    dt = DeltaTable(path, storage_options=storage_options)
    return dt.to_pyarrow_table().num_rows

def main():
    print("\n========== GOVERNANCE VALIDATION ==========")

    # 1. Vérifier les tables principales
    print("\n1. TABLE COUNTS")
    counts = {}

    for name, path in TABLES.items():
        counts[name] = get_count(path)
        print(f"[OK] {name}: {counts[name]:,} rows")

    # 2. Cohérence Bronze / Silver / Quarantine
    print("\n2. DATA RECONCILIATION")
    assert counts["bronze"] == counts["silver"] + counts["quarantine"], \
        "Bronze != Silver + Quarantine"

    print("[OK] Bronze = Silver + Quarantine")

    assert counts["bronze"] == 11_077_206
    assert counts["silver"] == 10_493_993
    assert counts["quarantine"] == 583_213

    print("[OK] Expected row counts match")

    # 3. Vérifier les logs de gouvernance
    print("\n3. GOVERNANCE LOGS")
    manager = GovernanceManager()

    quality_path = "s3://gold/metadata/quality_log"
    lineage_path = "s3://gold/metadata/lineage_log"
    catalog_path = "s3://gold/metadata/data_catalog"

    quality = DeltaTable(
        quality_path, storage_options=storage_options
    ).to_pyarrow_table()

    lineage = DeltaTable(
        lineage_path, storage_options=storage_options
    ).to_pyarrow_table()

    catalog = DeltaTable(
        catalog_path, storage_options=storage_options
    ).to_pyarrow_table()

    print(f"[OK] Quality log: {quality.num_rows} records")
    print(f"[OK] Lineage log: {lineage.num_rows} records")
    print(f"[OK] Data catalog: {catalog.num_rows} records")

    assert quality.num_rows >= 3
    assert lineage.num_rows >= 5
    assert catalog.num_rows == 6

    # 4. Vérifier les règles de qualité enregistrées
    print("\n4. QUALITY RECONCILIATION")

    for row in quality.to_pylist():
        assert row["rows_read"] == (
            row["rows_valid"] + row["rows_quarantined"]
        ), f"Inconsistent quality log: {row['batch_id']}"

    print("[OK] All quality records are consistent")

    print("\n========== GOVERNANCE VALIDATION : SUCCESS ==========")

if __name__ == "__main__":
    main()
