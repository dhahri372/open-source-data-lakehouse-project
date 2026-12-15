
from src.processors.gold_processor import GoldProcessor

processor = GoldProcessor()

result = processor.process(
   batch_files=[
    "yellow_tripdata_2026-01.parquet",
    "yellow_tripdata_2026-02.parquet",
    "yellow_tripdata_2026-03.parquet"
]
)

print("\n========== GOLD TEST RESULT ==========")
print(result)
