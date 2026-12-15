
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

file_path = Path("data/raw/yellow_tripdata_2026-01.parquet")

print("1. Ouverture du fichier Parquet...")
parquet_file = pq.ParquetFile(file_path)

source_schema = parquet_file.schema_arrow

metadata_fields = [
    pa.field("_source_file", pa.string()),
    pa.field("_ingested_at", pa.string()),
    pa.field("_batch_id", pa.string()),
]

output_schema = source_schema
for field in metadata_fields:
    output_schema = output_schema.append(field)

filename = file_path.name
batch_id = file_path.stem
ingestion_time = "2026-12-14T00:00:00+00:00"

def generate_batches():
    for record_batch in parquet_file.iter_batches(batch_size=100_000):
        count = record_batch.num_rows

        arrays = list(record_batch.columns) + [
            pa.array([filename] * count, type=pa.string()),
            pa.array([ingestion_time] * count, type=pa.string()),
            pa.array([batch_id] * count, type=pa.string()),
        ]

        yield pa.RecordBatch.from_arrays(
            arrays,
            schema=output_schema
        )

print("2. Création du RecordBatchReader...")

reader = pa.RecordBatchReader.from_batches(
    output_schema,
    generate_batches()
)

print("3. Lecture du premier bloc...")
first_batch = reader.read_next_batch()

print("Nombre de lignes :", first_batch.num_rows)
print("Nombre de colonnes :", first_batch.num_columns)
print("Colonnes metadata :", [
    "_source_file",
    "_ingested_at",
    "_batch_id"
])
print("TEST PYARROW : OK")
