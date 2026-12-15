
from deltalake import DeltaTable
from src.utils.governance import GovernanceManager

manager = GovernanceManager()

print("\n========== DATA CATALOG ==========")

result = manager.generate_catalog()

print("\nCatalog result:")
print(result)

# Verify the generated catalog
catalog = DeltaTable(
    manager.catalog_path,
    storage_options=manager.storage_options
)

table = catalog.to_pyarrow_table()

print("\n========== CATALOG CONTENT ==========")
print("Registered tables:", table.num_rows)
print("Catalog Delta version:", catalog.version())

for row in table.to_pylist():
    print(
        f"\nLayer: {row['layer']}"
        f"\nTable: {row['table_name']}"
        f"\nVersion: {row['delta_version']}"
        f"\nFiles: {row['file_count']}"
        f"\nColumns: {len(__import__('json').loads(row['columns']))}"
    )

print("\nDATA CATALOG : SUCCESS")
