
"""Demo 1: Delta Lake Schema Evolution."""

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from src.utils.storage import StorageClient
from src.utils.database import DuckDBClient

storage_options = StorageClient().get_storage_options()

# Table indépendante : ne touche pas à Bronze/nyc_taxi.
table_uri = "s3://bronze/schema_evolution_demo"

# 1. Ancien schéma : janvier
january = pa.table({
    "trip_id": ["T001", "T002"],
    "trip_distance": [2.5, 4.1],
    "_batch_id": ["2026-01", "2026-01"]
})

write_deltalake(
    table_uri,
    january,
    mode="overwrite",
    partition_by=["_batch_id"],
    schema_mode="overwrite",
    storage_options=storage_options
)

print("Janvier écrit avec l'ancien schéma.")

# 2. Ancien schéma : février
february = pa.table({
    "trip_id": ["T003", "T004"],
    "trip_distance": [3.2, 5.7],
    "_batch_id": ["2026-02", "2026-02"]
})

write_deltalake(
    table_uri,
    february,
    mode="append",
    storage_options=storage_options
)

print("Février écrit avec l'ancien schéma.")

# 3. Nouveau schéma : mars
march = pa.table({
    "trip_id": ["T005", "T006"],
    "trip_distance": [6.3, 8.2],
    "airport_trip": [True, False],
    "_batch_id": ["2026-03", "2026-03"]
})

write_deltalake(
    table_uri,
    march,
    mode="append",
    schema_mode="merge",
    storage_options=storage_options
)

print("Mars écrit avec la nouvelle colonne airport_trip.")

# 4. Vérification du schéma et des données
delta_table = DeltaTable(
    table_uri,
    storage_options=storage_options
)

print("\nSchéma final :")
print(delta_table.schema().to_arrow())

with DuckDBClient() as conn:
    files = delta_table.file_uris()

    result = conn.execute("""
    SELECT
        _batch_id,
        COUNT(*) AS total_rows,
        COUNT(airport_trip) AS non_null_airport_trip,
        COUNT(*) - COUNT(airport_trip) AS null_airport_trip
    FROM read_parquet(
        ?,
        hive_partitioning = true,
        union_by_name = true
    )
    GROUP BY _batch_id
    ORDER BY _batch_id
""", [files]).fetchall()

    print("\nVérification des données :")
    for row in result:
        print(row)

print("\nVersion Delta :", delta_table.version())
print("SCHEMA EVOLUTION : SUCCESS")
