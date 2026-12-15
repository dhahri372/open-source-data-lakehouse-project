
"""Silver layer: NYC Taxi cleaning, quality checks and enrichment."""

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Dict, Any
from uuid import uuid4

import pyarrow.parquet as pq
import pyarrow as pa

from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

from src.processors.base_processor import BaseProcessor
from src.utils.database import DuckDBClient
from src.utils.governance import GovernanceManager
from src.config import get_config


class SilverProcessor(BaseProcessor):
    """Transform Bronze NYC Taxi data into validated Silver Delta tables."""

    def __init__(self):
        super().__init__()
        self.governance = GovernanceManager()

    def _validate_config(self) -> None:
        self.bronze_bucket = self._get_bucket("bronze")
        self.silver_bucket = self._get_bucket("silver")

        self.raw_path = Path(get_config("dataset", "raw_path"))
        self.lookup_file = get_config(
            "dataset", "lookup_file", default="taxi_zone_lookup.csv"
        )
        self.batches = get_config("dataset", "batches", default=[])

        self.storage_options = self.storage.get_storage_options()

        self.bronze_uri = f"s3://{self.bronze_bucket}/nyc_taxi"
        self.silver_uri = f"s3://{self.silver_bucket}/nyc_taxi"
        self.quarantine_uri = (
            f"s3://{self.silver_bucket}/nyc_taxi_quarantine"
        )

        if not self.batches:
            raise ValueError("No batches configured")

        self.lookup_path = self.raw_path / self.lookup_file

        if not self.lookup_path.is_file():
            raise FileNotFoundError(
                f"Taxi zone lookup not found: {self.lookup_path}"
            )

        self.storage.create_bucket(self.silver_bucket)

        self.logger.info(f"Bronze source: {self.bronze_uri}")
        self.logger.info(f"Silver destination: {self.silver_uri}")
        self.logger.info(f"Quarantine destination: {self.quarantine_uri}")

    @staticmethod
    def _sql_string(value: str) -> str:
        """Safely quote a SQL string literal."""
        return "'" + str(value).replace("'", "''") + "'"

    def _table_exists(self, table_uri: str) -> bool:
        try:
            DeltaTable(
                table_uri,
                storage_options=self.storage_options
            )
            return True
        except TableNotFoundError:
            return False

    def _get_delta_version(self, table_uri: str):
        """Return the current Delta version, or None if table is absent."""
        if not self._table_exists(table_uri):
            return None

        return DeltaTable(
            table_uri,
            storage_options=self.storage_options
        ).version()

    def _write_parquet_to_delta(
        self,
        parquet_path: Path,
        table_uri: str,
        batch_id: str
    ) -> int:
        """Write a local Parquet file to Delta progressively."""

        parquet_file = pq.ParquetFile(parquet_path)
        count = parquet_file.metadata.num_rows

        predicate = f"_batch_id = {self._sql_string(batch_id)}"

        if count == 0:
            if self._table_exists(table_uri):
                DeltaTable(
                    table_uri,
                    storage_options=self.storage_options
                ).delete(predicate=predicate)

            return 0

        batches = parquet_file.iter_batches(batch_size=100_000)

        reader = pa.RecordBatchReader.from_batches(
            parquet_file.schema_arrow,
            batches
        )

        if self._table_exists(table_uri):
            write_deltalake(
                table_uri,
                reader,
                mode="overwrite",
                predicate=predicate,
                schema_mode="merge",
                storage_options=self.storage_options
            )
        else:
            write_deltalake(
                table_uri,
                reader,
                mode="append",
                partition_by=["_batch_id"],
                schema_mode="merge",
                storage_options=self.storage_options
            )

        return count

    def _build_sql(
        self,
        parquet_files: list,
        batch_id: str
    ) -> str:
        """Build the NYC Taxi validation and enrichment SQL."""

        files_sql = "[" + ",".join(
            self._sql_string(path) for path in parquet_files
        ) + "]"

        lookup_sql = self._sql_string(
            self.lookup_path.resolve().as_posix()
        )

        batch_sql = self._sql_string(batch_id)

        return f"""
            WITH source AS (
                SELECT *
                FROM read_parquet(
                    {files_sql},
                    hive_partitioning = true
                )
                WHERE _batch_id = {batch_sql}
            ),

            enriched AS (
                SELECT
                    b.*,

                    TRY_CAST(
                        b.tpep_pickup_datetime AS TIMESTAMP
                    ) AS pickup_timestamp,

                    TRY_CAST(
                        b.tpep_dropoff_datetime AS TIMESTAMP
                    ) AS dropoff_timestamp,

                    TRY_CAST(b.trip_distance AS DOUBLE)
                        AS distance_value,

                    TRY_CAST(b.passenger_count AS DOUBLE)
                        AS passenger_value,

                    TRY_CAST(b.fare_amount AS DOUBLE)
                        AS fare_value,

                    TRY_CAST(b.total_amount AS DOUBLE)
                        AS total_value,

                    p.Borough AS pickup_borough,
                    p.Zone AS pickup_zone,
                    p.service_zone AS pickup_service_zone,

                    d.Borough AS dropoff_borough,
                    d.Zone AS dropoff_zone,
                    d.service_zone AS dropoff_service_zone

                FROM source b

                LEFT JOIN read_csv_auto(
                    {lookup_sql},
                    header = true
                ) p
                    ON TRY_CAST(b.PULocationID AS INTEGER)
                       = TRY_CAST(p.LocationID AS INTEGER)

                LEFT JOIN read_csv_auto(
                    {lookup_sql},
                    header = true
                ) d
                    ON TRY_CAST(b.DOLocationID AS INTEGER)
                       = TRY_CAST(d.LocationID AS INTEGER)
            ),

            derived AS (
                SELECT
                    *,

                    date_diff(
                        'second',
                        pickup_timestamp,
                        dropoff_timestamp
                    ) / 60.0 AS trip_duration_minutes,

                    CAST(pickup_timestamp AS DATE)
                        AS pickup_date,

                    EXTRACT(
                        HOUR FROM pickup_timestamp
                    ) AS pickup_hour,

                    md5(concat_ws(
                        '|',
                        COALESCE(CAST(VendorID AS VARCHAR), ''),
                        COALESCE(CAST(pickup_timestamp AS VARCHAR), ''),
                        COALESCE(CAST(dropoff_timestamp AS VARCHAR), ''),
                        COALESCE(CAST(PULocationID AS VARCHAR), ''),
                        COALESCE(CAST(DOLocationID AS VARCHAR), ''),
                        COALESCE(CAST(trip_distance AS VARCHAR), ''),
                        COALESCE(CAST(total_amount AS VARCHAR), '')
                    )) AS trip_id

                FROM enriched
            ),

            ranked AS (
                SELECT
                    *,

                    ROW_NUMBER() OVER (
                        PARTITION BY
                            VendorID,
                            pickup_timestamp,
                            dropoff_timestamp,
                            PULocationID,
                            DOLocationID,
                            trip_distance,
                            total_amount
                        ORDER BY _ingested_at
                    ) AS duplicate_rank

                FROM derived
            ),

            classified AS (
                SELECT
                    *,

                    concat(
                        CASE
                            WHEN pickup_timestamp IS NULL
                              OR dropoff_timestamp IS NULL
                            THEN 'missing_or_invalid_datetime;'
                            ELSE ''
                        END,

                        CASE
                            WHEN pickup_timestamp IS NOT NULL
                             AND dropoff_timestamp IS NOT NULL
                             AND dropoff_timestamp <= pickup_timestamp
                            THEN 'invalid_trip_duration;'
                            ELSE ''
                        END,

                        CASE
                            WHEN distance_value IS NULL
                              OR distance_value <= 0
                              OR distance_value > 200
                            THEN 'invalid_trip_distance;'
                            ELSE ''
                        END,

                        CASE
                            WHEN passenger_value IS NOT NULL
                             AND (
                                passenger_value < 0
                                OR passenger_value > 8
                             )
                            THEN 'invalid_passenger_count;'
                            ELSE ''
                        END,

                        CASE
                            WHEN fare_value IS NULL
                              OR fare_value < 0
                              OR fare_value > 1000
                            THEN 'invalid_fare_amount;'
                            ELSE ''
                        END,

                        CASE
                            WHEN total_value IS NULL
                              OR total_value < 0
                              OR total_value > 1500
                            THEN 'invalid_total_amount;'
                            ELSE ''
                        END,

                        CASE
                            WHEN pickup_zone IS NULL
                              OR dropoff_zone IS NULL
                            THEN 'unknown_taxi_zone;'
                            ELSE ''
                        END,

                        CASE
                            WHEN duplicate_rank > 1
                            THEN 'duplicate_trip;'
                            ELSE ''
                        END

                    ) AS _quality_errors

                FROM ranked
            )

            SELECT *
            FROM classified
        """

    def process(self, batch_file=None, **kwargs) -> Dict[str, Any]:
        """Process Bronze batches into Silver and Quarantine."""

        run_id = str(uuid4())

        try:
            delta_table = DeltaTable(
                self.bronze_uri,
                storage_options=self.storage_options
            )

            parquet_files = delta_table.file_uris()
            bronze_version = delta_table.version()

            if not parquet_files:
                raise ValueError("Bronze Delta table contains no files")

            files_processed = []

            for filename in (
                [batch_file] if batch_file else self.batches
            ):
                batch_id = Path(filename).stem

                self.logger.info(
                    f"Processing Silver batch: {batch_id} "
                    f"(run_id={run_id})"
                )

                with TemporaryDirectory(
                    prefix="nyc_taxi_silver_"
                ) as temp_dir:

                    temp_path = Path(temp_dir)

                    all_path = temp_path / "classified.parquet"
                    valid_path = temp_path / "valid.parquet"
                    invalid_path = temp_path / "quarantine.parquet"

                    query = self._build_sql(
                        parquet_files,
                        batch_id
                    )

                    with DuckDBClient() as conn:

                        conn.execute(
                            f"""
                            COPY (
                                {query}
                            )
                            TO {self._sql_string(all_path.as_posix())}
                            (
                                FORMAT PARQUET,
                                COMPRESSION ZSTD
                            )
                            """
                        )

                        conn.execute(
                            f"""
                            COPY (
                                SELECT *
                                FROM read_parquet(
                                    {self._sql_string(all_path.as_posix())}
                                )
                                WHERE _quality_errors = ''
                            )
                            TO {self._sql_string(valid_path.as_posix())}
                            (
                                FORMAT PARQUET,
                                COMPRESSION ZSTD
                            )
                            """
                        )

                        conn.execute(
                            f"""
                            COPY (
                                SELECT *
                                FROM read_parquet(
                                    {self._sql_string(all_path.as_posix())}
                                )
                                WHERE _quality_errors <> ''
                            )
                            TO {self._sql_string(invalid_path.as_posix())}
                            (
                                FORMAT PARQUET,
                                COMPRESSION ZSTD
                            )
                            """
                        )

                        classified_count = conn.execute(
                            f"""
                            SELECT COUNT(*)
                            FROM read_parquet(
                                {self._sql_string(all_path.as_posix())}
                            )
                            """
                        ).fetchone()[0]

                    # Capture versions before writing.
                    silver_version_before = self._get_delta_version(
                        self.silver_uri
                    )
                    quarantine_version_before = self._get_delta_version(
                        self.quarantine_uri
                    )

                    # Write valid rows.
                    valid_count = self._write_parquet_to_delta(
                        valid_path,
                        self.silver_uri,
                        batch_id
                    )

                    # Write rejected rows.
                    quarantine_count = self._write_parquet_to_delta(
                        invalid_path,
                        self.quarantine_uri,
                        batch_id
                    )

                    # Capture versions after writing.
                    silver_version_after = self._get_delta_version(
                        self.silver_uri
                    )
                    quarantine_version_after = self._get_delta_version(
                        self.quarantine_uri
                    )

                    # Quality governance log.
                    self.governance.log_quality(
                        batch_id=batch_id,
                        rows_read=classified_count,
                        rows_valid=valid_count,
                        rows_quarantined=quarantine_count,
                        status="success",
                        run_id=run_id
                    )

                    # Bronze -> Silver lineage.
                    if silver_version_after is not None:
                        self.governance.log_lineage(
                            batch_id=batch_id,
                            input_table=self.bronze_uri,
                            input_version=bronze_version,
                            output_table=self.silver_uri,
                            output_version=silver_version_after,
                            operation=(
                                "append"
                                if silver_version_before is None
                                else "overwrite_batch"
                            ),
                            run_id=run_id
                        )

                    # Bronze -> Quarantine lineage.
                    if quarantine_version_after is not None:
                        self.governance.log_lineage(
                            batch_id=batch_id,
                            input_table=self.bronze_uri,
                            input_version=bronze_version,
                            output_table=self.quarantine_uri,
                            output_version=quarantine_version_after,
                            operation=(
                                "append"
                                if quarantine_version_before is None
                                else "overwrite_batch"
                            ),
                            run_id=run_id
                        )

                    self._track_metrics(
                        layer="silver",
                        table="nyc_taxi",
                        count=valid_count
                    )

                    self.logger.info(
                        f"Batch {batch_id}: "
                        f"{classified_count} classified, "
                        f"{valid_count} valid, "
                        f"{quarantine_count} quarantined"
                    )

                    files_processed.append({
                        "batch_id": batch_id,
                        "records_read": classified_count,
                        "records_written": valid_count,
                        "records_quarantined": quarantine_count,
                        "silver_version": silver_version_after,
                        "quarantine_version": quarantine_version_after,
                        "run_id": run_id,
                        "status": "success"
                    })

            return {
                "silver_table": self.silver_uri,
                "quarantine_table": self.quarantine_uri,
                "run_id": run_id,
                "batches_processed": len(files_processed),
                "total_read": sum(
                    item["records_read"] for item in files_processed
                ),
                "total_written": sum(
                    item["records_written"] for item in files_processed
                ),
                "total_quarantined": sum(
                    item["records_quarantined"]
                    for item in files_processed
                ),
                "results": files_processed,
                "status": "success"
            }

        except Exception as e:
            self._handle_error(e, "silver_nyc_taxi_processing")


if __name__ == "__main__":
    processor = SilverProcessor()
    result = processor.process()

    print("\n========== SILVER PROCESSING RESULT ==========")
    print(result)


