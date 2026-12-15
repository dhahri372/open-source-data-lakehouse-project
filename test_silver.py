
from src.processors.silver_processor import SilverProcessor

processor = SilverProcessor()

result = processor.process(
    batch_file="yellow_tripdata_2026-03.parquet"
)

print("\n========== SILVER TEST RESULT ==========")
print(result)
