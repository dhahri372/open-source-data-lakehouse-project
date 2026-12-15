import csv
from pathlib import Path

file_path = Path("data/raw/taxi_zone_lookup.csv")

with open(file_path, "r", encoding="utf-8-sig", newline="") as f:
    reader = csv.DictReader(f)

    print("COLONNES :")
    print(reader.fieldnames)

    print("\nPREMIÈRES LIGNES :")
    for i, row in enumerate(reader):
        print(row)
        if i == 4:
            break