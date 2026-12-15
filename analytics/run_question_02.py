
"""Business Question 02: Top 10 busiest days."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import duckdb
import matplotlib.pyplot as plt

from deltalake import DeltaTable
from src.utils.storage import StorageClient

SQL_FILE = ROOT / "analytics" / "sql" / "question_02.sql"
RESULT_FILE = ROOT / "analytics" / "results" / "question_02.csv"
CHART_FILE = ROOT / "analytics" / "charts" / "question_02.png"

GOLD_PATH = "s3://gold/daily_trip_summary"

storage_options = StorageClient().get_storage_options()
dt = DeltaTable(GOLD_PATH, storage_options=storage_options)

files = dt.file_uris()

if not files:
    raise RuntimeError("No active Gold Parquet files found.")

print(f"Gold Delta version: {dt.version()}")
print(f"Active Parquet files: {len(files)}")

query = SQL_FILE.read_text(encoding="utf-8")

files_sql = "[" + ", ".join(
    "'" + path.replace("'", "''") + "'"
    for path in files
) + "]"

query = query.replace("'GOLD_FILES'", files_sql)

conn = duckdb.connect(":memory:")

try:
    conn.execute("INSTALL httpfs")
    conn.execute("LOAD httpfs")

    conn.execute("SET s3_region='us-east-1'")
    conn.execute("SET s3_access_key_id='nyc_taxi_access'")
    conn.execute("SET s3_secret_access_key='nyc_taxi_secret'")
    conn.execute("SET s3_endpoint='localhost:8333'")
    conn.execute("SET s3_url_style='path'")
    conn.execute("SET s3_use_ssl=false")

    df = conn.execute(query).fetchdf()

finally:
    conn.close()

if df.empty:
    raise RuntimeError("Query returned no results.")

RESULT_FILE.parent.mkdir(parents=True, exist_ok=True)
df.to_csv(RESULT_FILE, index=False, encoding="utf-8")

CHART_FILE.parent.mkdir(parents=True, exist_ok=True)

plt.figure(figsize=(11, 6))
plt.bar(
    df["pickup_date"].astype(str),
    df["total_trips"]
)

plt.title("Top 10 Busiest Days")
plt.xlabel("Pickup Date")
plt.ylabel("Total Trips")
plt.xticks(rotation=45, ha="right")
plt.tight_layout()

plt.savefig(CHART_FILE, dpi=150)
plt.close()

print("\n========== QUESTION 02 ==========")
print("Top 10 busiest days:\n")
print(df.to_string(index=False))

print(f"\nCSV generated: {RESULT_FILE}")
print(f"Chart generated: {CHART_FILE}")
print("\nQUESTION 02 : SUCCESS")
