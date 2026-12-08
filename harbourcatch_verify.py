#!/usr/bin/env python3
"""Validate HarbourCatch generated CSV files without loading the fact table into RAM."""

from pathlib import Path
import csv

BASE_DIR = Path(__file__).resolve().parent
FACT = BASE_DIR / "data" / "raw" / "landings.csv"
DIM_DIR = BASE_DIR / "data" / "dimensions"

EXPECTED_COLUMNS = [
    "landing_id", "landing_date", "year", "month",
    "port_id", "port_name", "coast",
    "vessel_id", "fleet_segment",
    "species_id", "species_name", "species_group",
    "fishing_zone_id", "fishing_zone",
    "catch_t", "value_eur", "price_per_kg_eur",
    "fishing_days", "juvenile_catch_t"
]

def count_csv_rows(path):
    with path.open("r", encoding="utf-8", newline="") as f:
        return sum(1 for _ in f) - 1  # exclude header

def main():
    print("HARBOURCATCH DATA VALIDATION")
    print("=" * 45)

    if not FACT.exists():
        raise FileNotFoundError(f"Fact file not found: {FACT}")

    with FACT.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        actual_columns = reader.fieldnames
        print(f"Fact columns found: {len(actual_columns)}")
        missing = sorted(set(EXPECTED_COLUMNS) - set(actual_columns))
        extra = sorted(set(actual_columns) - set(EXPECTED_COLUMNS))
        print("Missing columns:", missing if missing else "None")
        print("Unexpected columns:", extra if extra else "None")

        print("\nFirst 3 data records:")
        for i, row in enumerate(reader):
            if i == 3:
                break
            print(row)

    fact_rows = count_csv_rows(FACT)
    print(f"\nFact rows (excluding header): {fact_rows:,}")
    print(f"Fact file size: {FACT.stat().st_size:,} bytes")

    expected_dims = {
        "ports.csv": 12,
        "vessels.csv": 5000,
        "species.csv": 12,
        "fishing_zones.csv": 6,
    }

    print("\nDimension table checks:")
    for filename, expected in expected_dims.items():
        path = DIM_DIR / filename
        if not path.exists():
            print(f"FAIL: {filename} is missing")
            continue
        rows = count_csv_rows(path)
        status = "PASS" if rows == expected else "CHECK"
        print(f"{status}: {filename}: {rows:,} rows (expected {expected:,})")

    if fact_rows == 1_005_000 and not missing:
        print("\nOVERALL: PASS — fact row count and schema look correct.")
    else:
        print("\nOVERALL: CHECK — inspect the counts/schema above.")

if __name__ == "__main__":
    main()
