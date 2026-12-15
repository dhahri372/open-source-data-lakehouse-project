
"""Business Question 03: Top 10 busiest NYC pickup zones."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import duckdb
import matplotlib.pyplot as plt

from deltalake import DeltaTable
from src.utils.storage import StorageClient


SQL_FILE = ROOT / "analytics" / "sql" / "question_03.sql"
RESULT_FILE = ROOT / "analytics" / "results" / "question_03.csv"
CHART_FILE = ROOT / "analytics" / "charts" / "question_03.png"

GOLD_PATH = "s3://gold/zone_performance"


# 1. Read Gold Delta table
storage_options = StorageClient().get_storage_options()

dt = DeltaTable(
    GOLD_PATH,
    storage_options=storage_options
)

files = dt.file_uris()

if not files:
    raise RuntimeError("No active Gold Parquet files found.")

print(f"Gold Delta version: {dt.version()}")
print(f"Active Parquet files: {len(files)}")


# 2. Prepare SQL query
query = SQL_FILE.read_text(encoding="utf-8")

files_sql = "[" + ", ".join(
    "'" + path.replace("'", "''") + "'"
    for path in files
) + "]"

query = query.replace("'GOLD_FILES'", files_sql)


# 3. Execute with DuckDB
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


# 4. Export CSV
if df.empty:
    raise RuntimeError("Query returned no results.")

RESULT_FILE.parent.mkdir(parents=True, exist_ok=True)

df.to_csv(
    RESULT_FILE,
    index=False,
    encoding="utf-8"
)


# 5. Generate chart
CHART_FILE.parent.mkdir(parents=True, exist_ok=True)

labels = (
    df["zone"].astype(str)
    + " ("
    + df["borough"].astype(str)
    + ")"
)

plt.figure(figsize=(12, 7))

plt.barh(
    labels.iloc[::-1],
    df["total_trips"].iloc[::-1]
)

plt.title("Top 10 NYC Pickup Zones by Trip Volume")
plt.xlabel("Total Trips")
plt.ylabel("Pickup Zone")
plt.tight_layout()

plt.savefig(CHART_FILE, dpi=150)
plt.close()


# 6. Display results
print("\n========== QUESTION 03 ==========")
print("Top 10 pickup zones by trip volume:\n")

print(df.to_string(index=False))

print(f"\nCSV generated: {RESULT_FILE}")
print(f"Chart generated: {CHART_FILE}")

print("\nQUESTION 03 : SUCCESS")
