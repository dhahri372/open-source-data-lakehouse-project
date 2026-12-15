
import pyarrow.parquet as pq
from pathlib import Path

data_path = Path("data/raw")

for file in sorted(data_path.glob("yellow_tripdata_*.parquet")):
    print(f"\n{'=' * 60}")
    print(f"FICHIER : {file.name}")
    print(f"{'=' * 60}")

    parquet = pq.ParquetFile(file)
    print(parquet.schema)
    print("Nombre de lignes :", parquet.metadata.num_rows)
