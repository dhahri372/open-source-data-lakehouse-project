
"""Governance utilities: Quality Log, Lineage Log and Data Catalog."""

from datetime import datetime, timezone
import json
from typing import Optional

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

from src.utils.storage import StorageClient


class GovernanceManager:
    """Manage Delta Lake governance metadata."""

    def __init__(self):
        self.storage = StorageClient()
        self.storage_options = self.storage.get_storage_options()

        self.bucket = "gold"
        self.base_path = f"s3://{self.bucket}/metadata"

        self.quality_path = f"{self.base_path}/quality_log"
        self.lineage_path = f"{self.base_path}/lineage_log"
        self.catalog_path = f"{self.base_path}/data_catalog"

        self.storage.create_bucket(self.bucket)

    @staticmethod
    def _now():
        return datetime.now(timezone.utc).isoformat()

    def _append(self, path: str, table: pa.Table):
        """Append records to a Delta metadata table."""
        write_deltalake(
            path,
            table,
            mode="append",
            storage_options=self.storage_options
        )

    def log_quality(
        self,
        batch_id: str,
        rows_read: int,
        rows_valid: int,
        rows_quarantined: int,
        status: str = "success",
        run_id: Optional[str] = None
    ):
        """Record Silver quality statistics for one batch."""

        schema = pa.schema([
            ("run_id", pa.string()),
            ("batch_id", pa.string()),
            ("layer", pa.string()),
            ("table_name", pa.string()),
            ("rows_read", pa.int64()),
            ("rows_valid", pa.int64()),
            ("rows_quarantined", pa.int64()),
            ("status", pa.string()),
            ("recorded_at", pa.string())
        ])

        record = {
            "run_id": run_id or self._now(),
            "batch_id": batch_id,
            "layer": "silver",
            "table_name": "nyc_taxi",
            "rows_read": rows_read,
            "rows_valid": rows_valid,
            "rows_quarantined": rows_quarantined,
            "status": status,
            "recorded_at": self._now()
        }

        table = pa.Table.from_pylist([record], schema=schema)
        self._append(self.quality_path, table)

    def log_lineage(
        self,
        batch_id: str,
        input_table: str,
        input_version: int,
        output_table: str,
        output_version: int,
        operation: str,
        run_id: Optional[str] = None
    ):
        """Record the relationship between two Delta table versions."""

        schema = pa.schema([
            ("run_id", pa.string()),
            ("batch_id", pa.string()),
            ("input_table", pa.string()),
            ("input_version", pa.int64()),
            ("output_table", pa.string()),
            ("output_version", pa.int64()),
            ("operation", pa.string()),
            ("recorded_at", pa.string())
        ])

        record = {
            "run_id": run_id or self._now(),
            "batch_id": batch_id,
            "input_table": input_table,
            "input_version": input_version,
            "output_table": output_table,
            "output_version": output_version,
            "operation": operation,
            "recorded_at": self._now()
        }

        table = pa.Table.from_pylist([record], schema=schema)
        self._append(self.lineage_path, table)

    def generate_catalog(self):
        """Discover the project Delta tables and generate a catalog."""

        tables = [
            ("bronze", "nyc_taxi", "s3://bronze/nyc_taxi"),
            ("silver", "nyc_taxi", "s3://silver/nyc_taxi"),
            ("silver", "nyc_taxi_quarantine",
             "s3://silver/nyc_taxi_quarantine"),
            ("gold", "daily_trip_summary",
             "s3://gold/daily_trip_summary"),
            ("gold", "zone_performance",
             "s3://gold/zone_performance"),
            ("gold", "hourly_demand",
             "s3://gold/hourly_demand")
        ]

        schema = pa.schema([
            ("layer", pa.string()),
            ("table_name", pa.string()),
            ("table_path", pa.string()),
            ("delta_version", pa.int64()),
            ("file_count", pa.int64()),
            ("partition_columns", pa.string()),
            ("columns", pa.string()),
            ("generated_at", pa.string())
        ])

        records = []

        for layer, table_name, path in tables:
            try:
                dt = DeltaTable(
                    path,
                    storage_options=self.storage_options
                )

                arrow_schema = dt.schema().to_arrow()

                columns = [
                    {
                        "name": field.name,
                        "type": str(field.type)
                    }
                    for field in arrow_schema
                ]

                records.append({
                    "layer": layer,
                    "table_name": table_name,
                    "table_path": path,
                    "delta_version": dt.version(),
                    "file_count": len(dt.file_uris()),
                    "partition_columns": json.dumps(
                        dt.metadata().partition_columns
                    ),
                    "columns": json.dumps(columns),
                    "generated_at": self._now()
                })

                print(
                    f"[OK] {layer}/{table_name} "
                    f"(version={dt.version()})"
                )

            except TableNotFoundError:
                print(f"[WARNING] Table not found: {path}")

        if not records:
            raise RuntimeError("No Delta tables found for catalog.")

        catalog = pa.Table.from_pylist(records, schema=schema)

        write_deltalake(
            self.catalog_path,
            catalog,
            mode="overwrite",
            schema_mode="overwrite",
            storage_options=self.storage_options
        )

        print(f"\nCatalog generated: {self.catalog_path}")
        print(f"Tables registered: {len(records)}")

        return {
            "status": "success",
            "tables_registered": len(records),
            "catalog_path": self.catalog_path
        }
