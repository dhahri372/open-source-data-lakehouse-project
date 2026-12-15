
"""Business Question 01: Top 10 revenue-generating days."""

import sys
from pathlib import Path

# Add project root to Python path
ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import duckdb
import matplotlib.pyplot as plt

from deltalake import DeltaTable
from src.utils.storage import StorageClient


# =====================================================
# 1. PROJECT PATHS
# =====================================================

SQL_FILE = ROOT / "analytics" / "sql" / "question_01.sql"
RESULT_FILE = ROOT / "analytics" / "results" / "question_01.csv"
CHART_FILE = ROOT / "analytics" / "charts" / "question_01.png"

# Gold Delta table
GOLD_PATH = "s3://gold/daily_trip_summary"


# =====================================================
# 2. GET DELTA TABLE FILES
# =====================================================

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


# =====================================================
# 3. READ AND PREPARE SQL QUERY
# =====================================================

query = SQL_FILE.read_text(encoding="utf-8")

files_sql = "[" + ", ".join(
    "'" + path.replace("'", "''") + "'"
    for path in files
) + "]"

query = query.replace("'GOLD_FILES'", files_sql)


# =====================================================
# 4. CONNECT TO DUCKDB
# =====================================================

conn = duckdb.connect(":memory:")

try:
    conn.execute("INSTALL httpfs")
    conn.execute("LOAD httpfs")

    # SeaweedFS S3 configuration
    conn.execute("SET s3_region='us-east-1'")
    conn.execute("SET s3_access_key_id='nyc_taxi_access'")
    conn.execute("SET s3_secret_access_key='nyc_taxi_secret'")
    conn.execute("SET s3_endpoint='localhost:8333'")
    conn.execute("SET s3_url_style='path'")
    conn.execute("SET s3_use_ssl=false")

    # Execute SQL query
    df = conn.execute(query).fetchdf()

finally:
    conn.close()


# =====================================================
# 5. EXPORT CSV
# =====================================================

if df.empty:
    raise RuntimeError("Query returned no results.")

RESULT_FILE.parent.mkdir(parents=True, exist_ok=True)

df.to_csv(
    RESULT_FILE,
    index=False,
    encoding="utf-8"
)


# =====================================================
# 6. GENERATE CHART
# =====================================================

CHART_FILE.parent.mkdir(parents=True, exist_ok=True)

plt.figure(figsize=(11, 6))

plt.bar(
    df["pickup_date"].astype(str),
    df["total_revenue"]
)

plt.title("Top 10 Revenue-Generating Days")
plt.xlabel("Pickup Date")
plt.ylabel("Total Revenue")

plt.xticks(rotation=45, ha="right")
plt.tight_layout()

plt.savefig(
    CHART_FILE,
    dpi=150
)

plt.close()


# =====================================================
# 7. DISPLAY RESULTS
# =====================================================

print("\n========== QUESTION 01 ==========")
print("Top 10 revenue-generating days:\n")

print(df.to_string(index=False))

print(f"\nCSV generated: {RESULT_FILE}")
print(f"Chart generated: {CHART_FILE}")

print("\nQUESTION 01 : SUCCESS")
