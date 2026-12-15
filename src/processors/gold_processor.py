
"""Gold layer: NYC Taxi business aggregations using DuckDB and Delta Lake."""

from pathlib import Path
from typing import Dict, Any, List
from uuid import uuid4

import pyarrow as pa

from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

from src.processors.base_processor import BaseProcessor
from src.utils.database import DuckDBClient
from src.utils.governance import GovernanceManager
from src.config import get_config


class GoldProcessor(BaseProcessor):
    """Create business aggregations from Silver NYC Taxi data."""

    def __init__(self):
        super().__init__()
        self.governance = GovernanceManager()

    def _validate_config(self) -> None:
        self.silver_bucket = self._get_bucket("silver")
        self.gold_bucket = self._get_bucket("gold")
        self.storage_options = self.storage.get_storage_options()

        self.silver_path = f"s3://{self.silver_bucket}/nyc_taxi"

        self.storage.create_bucket(self.gold_bucket)

        self.logger.info(f"Silver source: {self.silver_path}")
        self.logger.info(f"Gold destination: s3://{self.gold_bucket}")

    @staticmethod
    def _sql_string(value: str) -> str:
        """Safely quote a SQL string."""
        return "'" + str(value).replace("'", "''") + "'"

    def _get_silver_files(self) -> List[str]:
        """Return active Parquet files from the Silver Delta table."""
        table = DeltaTable(
            self.silver_path,
            storage_options=self.storage_options
        )
        return table.file_uris()

    def _get_delta_version(self, table_path: str):
        """Return current Delta version, or None if table does not exist."""
        try:
            table = DeltaTable(
                table_path,
                storage_options=self.storage_options
            )
            return table.version()
        except TableNotFoundError:
            return None

    def _write_gold_table(
        self,
        table_name: str,
        arrow_table: pa.Table,
        batch_id: str
    ) -> int:
        """Replace one batch partition in a Gold Delta table."""

        table_path = f"s3://{self.gold_bucket}/{table_name}"
        predicate = f"_batch_id = {self._sql_string(batch_id)}"

        if arrow_table.num_rows == 0:
            self.logger.warning(
                f"No rows generated for {table_name}, batch {batch_id}"
            )
            return 0

        try:
            DeltaTable(
                table_path,
                storage_options=self.storage_options
            )
            table_exists = True

        except TableNotFoundError:
            table_exists = False

        if table_exists:
            write_deltalake(
                table_path,
                arrow_table,
                mode="overwrite",
                predicate=predicate,
                schema_mode="merge",
                storage_options=self.storage_options
            )
            self.logger.info(
                f"Replaced partition {batch_id} in {table_name}"
            )

        else:
            write_deltalake(
                table_path,
                arrow_table,
                mode="append",
                partition_by=["_batch_id"],
                storage_options=self.storage_options
            )
            self.logger.info(f"Created Gold table {table_name}")

        return arrow_table.num_rows

    def _build_aggregations(
        self,
        conn,
        silver_files: List[str],
        batch_id: str
    ) -> Dict[str, pa.Table]:
        """Calculate the three business aggregations for one batch."""

        files_sql = "[" + ", ".join(
            self._sql_string(path) for path in silver_files
        ) + "]"

        batch_filter = self._sql_string(batch_id)

        source = f"""
            read_parquet(
                {files_sql},
                hive_partitioning = true
            )
        """

        # 1. Daily trip summary
        daily_query = f"""
            SELECT
                _batch_id,
                pickup_date,
                COUNT(*) AS total_trips,
                COUNT(DISTINCT trip_id) AS unique_trips,
                COUNT(DISTINCT pickup_zone) AS active_pickup_zones,
                SUM(total_value) AS total_revenue,
                AVG(total_value) AS average_trip_revenue,
                AVG(distance_value) AS average_trip_distance,
                AVG(trip_duration_minutes) AS average_trip_duration,
                SUM(passenger_value) AS total_passengers
            FROM {source}
            WHERE _batch_id = {batch_filter}
              AND pickup_date IS NOT NULL
            GROUP BY _batch_id, pickup_date
            ORDER BY pickup_date
        """

        # 2. Pickup zone performance
        zone_query = f"""
            SELECT
                _batch_id,
                pickup_borough,
                pickup_zone,
                pickup_service_zone,
                COUNT(*) AS total_trips,
                SUM(total_value) AS total_revenue,
                AVG(total_value) AS average_trip_revenue,
                AVG(distance_value) AS average_trip_distance
            FROM {source}
            WHERE _batch_id = {batch_filter}
              AND pickup_zone IS NOT NULL
            GROUP BY
                _batch_id,
                pickup_borough,
                pickup_zone,
                pickup_service_zone
            ORDER BY total_trips DESC
        """

        # 3. Hourly demand
        hourly_query = f"""
            SELECT
                _batch_id,
                pickup_date,
                pickup_hour,
                COUNT(*) AS total_trips,
                SUM(total_value) AS total_revenue,
                AVG(total_value) AS average_trip_revenue,
                AVG(distance_value) AS average_trip_distance
            FROM {source}
            WHERE _batch_id = {batch_filter}
              AND pickup_date IS NOT NULL
              AND pickup_hour IS NOT NULL
            GROUP BY _batch_id, pickup_date, pickup_hour
            ORDER BY pickup_date, pickup_hour
        """

        queries = {
            "daily_trip_summary": daily_query,
            "zone_performance": zone_query,
            "hourly_demand": hourly_query,
        }

        results = {}

        for name, query in queries.items():
            self.logger.info(f"Calculating {name} for {batch_id}")

            results[name] = conn.execute(
                query
            ).to_arrow_table()

        return results

    def process(self, **kwargs) -> Dict[str, Any]:
        """Process configured batches, record lineage and generate catalog."""

        run_id = str(uuid4())

        try:
            batch_files = kwargs.get("batch_files")

            if batch_files is None:
                batch_files = get_config("dataset", "batches")

            if not batch_files:
                raise ValueError("No dataset batches configured")

            silver_table = DeltaTable(
                self.silver_path,
                storage_options=self.storage_options
            )

            silver_files = silver_table.file_uris()
            silver_version = silver_table.version()

            if not silver_files:
                raise ValueError("Silver table contains no active files")

            results = {}

            with DuckDBClient() as conn:

                for batch_file in batch_files:
                    batch_id = Path(batch_file).stem

                    self.logger.info(
                        f"Processing Gold batch: {batch_id} "
                        f"(run_id={run_id})"
                    )

                    aggregations = self._build_aggregations(
                        conn,
                        silver_files,
                        batch_id
                    )

                    batch_results = {}

                    for table_name, arrow_table in aggregations.items():

                        table_path = (
                            f"s3://{self.gold_bucket}/{table_name}"
                        )

                        version_before = self._get_delta_version(
                            table_path
                        )

                        rows = self._write_gold_table(
                            table_name=table_name,
                            arrow_table=arrow_table,
                            batch_id=batch_id
                        )

                        version_after = self._get_delta_version(
                            table_path
                        )

                        if rows > 0 and version_after is not None:
                            self.governance.log_lineage(
                                batch_id=batch_id,
                                input_table=self.silver_path,
                                input_version=silver_version,
                                output_table=table_path,
                                output_version=version_after,
                                operation=(
                                    "append"
                                    if version_before is None
                                    else "overwrite_batch"
                                ),
                                run_id=run_id
                            )

                        batch_results[table_name] = {
                            "status": "success",
                            "rows": rows,
                            "delta_version": version_after
                        }

                    results[batch_id] = batch_results

            # Automatically generate the Data Catalog after Gold processing.
            self.logger.info("Generating Data Catalog...")

            catalog_result = self.governance.generate_catalog()

            self.logger.info(
                f"Data Catalog generated successfully: "
                f"{catalog_result['tables_registered']} tables"
            )

            self.logger.info(
                f"Gold processing completed successfully "
                f"(run_id={run_id})"
            )

            return {
                "status": "success",
                "run_id": run_id,
                "silver_version": silver_version,
                "batches_processed": len(results),
                "results": results,
                "catalog": catalog_result
            }

        except Exception as error:
            self._handle_error(error, "gold_aggregation")


if __name__ == "__main__":
    processor = GoldProcessor()
    result = processor.process()

    print("\n========== GOLD PROCESSING RESULT ==========")
    print(result)


