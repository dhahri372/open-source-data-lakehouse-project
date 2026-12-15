
"""Bronze layer: Raw NYC Taxi data ingestion into Delta Lake."""

from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Any, Optional

import pyarrow as pa
import pyarrow.parquet as pq

from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

from src.processors.base_processor import BaseProcessor
from src.config import get_config


class BronzeProcessor(BaseProcessor):
    """
    Ingest raw NYC Taxi Parquet batches into Delta Lake.
    No business cleaning is performed in Bronze.
    """

    def _validate_config(self) -> None:
        self.bronze_bucket = self._get_bucket("bronze")
        self.raw_path = Path(get_config("dataset", "raw_path"))
        self.batches = get_config("dataset", "batches", default=[])

        self.table_uri = f"s3://{self.bronze_bucket}/nyc_taxi"
        self.storage_options = self.storage.get_storage_options()

        if not self.batches:
            raise ValueError("No batches configured in pipeline_config.yaml")

        self.storage.create_bucket(self.bronze_bucket)

        self.logger.info(f"Bronze table: {self.table_uri}")

    def _table_exists(self) -> bool:
        """Check whether the Bronze Delta table already exists."""
        try:
            DeltaTable(
                self.table_uri,
                storage_options=self.storage_options
            )
            return True
        except TableNotFoundError:
            return False

    def _build_batches(self, parquet_file, filename, batch_id, ingestion_time):
        """
        Read the source Parquet file in small batches.
        Add ingestion metadata without loading the entire file into RAM.
        """

        source_schema = parquet_file.schema_arrow

        metadata_fields = [
            pa.field("_source_file", pa.string()),
            pa.field("_ingested_at", pa.string()),
            pa.field("_batch_id", pa.string()),
        ]

        output_schema = source_schema
        for field in metadata_fields:
            if field.name in output_schema.names:
                raise ValueError(
                    f"Source already contains reserved column: {field.name}"
                )
            output_schema = output_schema.append(field)

        for record_batch in parquet_file.iter_batches(batch_size=100_000):
            row_count = record_batch.num_rows

            arrays = list(record_batch.columns) + [
                pa.array([filename] * row_count, type=pa.string()),
                pa.array([ingestion_time] * row_count, type=pa.string()),
                pa.array([batch_id] * row_count, type=pa.string()),
            ]

            yield pa.RecordBatch.from_arrays(
                arrays,
                schema=output_schema
            )

    def process(
        self,
        batch_file: Optional[str] = None,
        **kwargs
    ) -> Dict[str, Any]:

        try:
            files = [batch_file] if batch_file else self.batches

            results = []

            for filename in files:
                file_path = self.raw_path / filename

                if not file_path.is_file():
                    raise FileNotFoundError(
                        f"NYC Taxi batch not found: {file_path}"
                    )

                self.logger.info(f"Processing batch: {filename}")

                parquet_file = pq.ParquetFile(file_path)
                count = parquet_file.metadata.num_rows

                if count == 0:
                    self.logger.warning(f"Empty batch skipped: {filename}")
                    continue

                batch_id = Path(filename).stem
                ingestion_time = datetime.now(
                    timezone.utc
                ).isoformat()

                batches = self._build_batches(
                    parquet_file,
                    filename,
                    batch_id,
                    ingestion_time
                )

                # RecordBatchReader allows Delta Lake to consume
                # the data progressively.
                reader = pa.RecordBatchReader.from_batches(
                    self._get_output_schema(parquet_file),
                    batches
                )

                table_exists = self._table_exists()

                if table_exists:
                    # Replace only this batch on re-ingestion.
                    predicate = f"_batch_id = '{batch_id}'"

                    write_deltalake(
                        self.table_uri,
                        reader,
                        mode="overwrite",
                        predicate=predicate,
                        schema_mode="merge",
                        storage_options=self.storage_options
                    )
                else:
                    write_deltalake(
                        self.table_uri,
                        reader,
                        mode="append",
                        partition_by=["_batch_id"],
                        schema_mode="merge",
                        storage_options=self.storage_options
                    )

                self._track_metrics(
                    layer="bronze",
                    table="nyc_taxi",
                    count=count
                )

                self.logger.info(
                    f"Ingested {count} records from {filename}"
                )

                results.append({
                    "batch_id": batch_id,
                    "source_file": filename,
                    "count": count,
                    "status": "success"
                })

            return {
                "table": self.table_uri,
                "batches_processed": len(results),
                "total_records": sum(
                    item["count"] for item in results
                ),
                "results": results,
                "status": "success"
            }

        except Exception as e:
            self._handle_error(e, "bronze_nyc_taxi_ingestion")

    @staticmethod
    def _get_output_schema(parquet_file):
        """Return the source schema with the three metadata columns."""

        schema = parquet_file.schema_arrow

        for field in [
            pa.field("_source_file", pa.string()),
            pa.field("_ingested_at", pa.string()),
            pa.field("_batch_id", pa.string()),
        ]:
            if field.name in schema.names:
                raise ValueError(
                    f"Source already contains reserved column: {field.name}"
                )
            schema = schema.append(field)

        return schema


if __name__ == "__main__":
    processor = BronzeProcessor()
    result = processor.process()

    print("\n========== BRONZE INGESTION RESULT ==========")
    print(result)


