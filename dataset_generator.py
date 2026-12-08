#!/usr/bin/env python3
"""
HarbourCatch synthetic data generator
------------------------------------
Creates a fully synthetic fisheries-landings dataset for Lab 9, Subject 16.

Output:
  data/raw/landings.csv
  data/dimensions/ports.csv
  data/dimensions/vessels.csv
  data/dimensions/species.csv
  data/dimensions/fishing_zones.csv
  data/generation_summary.txt

The generator creates 1,000,000 valid records plus 5,000 deliberately dirty
records (about 0.5% of the staged file). No external dataset is used.
"""

from pathlib import Path
import numpy as np
import pandas as pd

SEED = 16016
VALID_ROWS = 1_000_000
DIRTY_ROWS = 5_000

BASE_DIR = Path(__file__).resolve().parent
RAW_DIR = BASE_DIR / "data" / "raw"
DIM_DIR = BASE_DIR / "data" / "dimensions"

# Synthetic port reference data. Names identify simulated port locations;
# the generated landings are NOT real observations from these ports.
PORTS = [
    ("P01", "Tabarka", "north"),
    ("P02", "Bizerte", "north"),
    ("P03", "La Goulette", "north"),
    ("P04", "Kelibia", "east"),
    ("P05", "Sousse", "east"),
    ("P06", "Monastir", "east"),
    ("P07", "Mahdia", "east"),
    ("P08", "Chebba", "east"),
    ("P09", "Sfax", "south"),
    ("P10", "Kerkennah", "south"),
    ("P11", "Gabes", "south"),
    ("P12", "Zarzis", "south"),
]

FLEET_SEGMENTS = ["coastal", "trawler", "purse_seine"]

SPECIES = [
    ("S01", "Sardine", "small_pelagic", 1.00, 2.8),
    ("S02", "European anchovy", "small_pelagic", 0.95, 3.2),
    ("S03", "Mackerel", "small_pelagic", 0.65, 4.5),
    ("S04", "Atlantic horse mackerel", "small_pelagic", 0.55, 3.8),
    ("S05", "European hake", "demersal", 0.45, 12.0),
    ("S06", "Red mullet", "demersal", 0.50, 10.0),
    ("S07", "Common octopus", "cephalopod", 0.35, 18.0),
    ("S08", "Cuttlefish", "cephalopod", 0.40, 11.0),
    ("S09", "White seabream", "demersal", 0.30, 8.5),
    ("S10", "Gilthead seabream", "demersal", 0.25, 14.0),
    ("S11", "Bluefin tuna", "large_pelagic", 0.12, 28.0),
    ("S12", "Common shrimp", "crustacean", 0.20, 22.0),
]

FISHING_ZONES = [
    ("Z01", "North coastal zone"),
    ("Z02", "Gulf of Tunis"),
    ("Z03", "Cap Bon zone"),
    ("Z04", "Central eastern zone"),
    ("Z05", "Gulf of Gabes"),
    ("Z06", "Southern offshore zone"),
]

def main():
    rng = np.random.default_rng(SEED)
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    DIM_DIR.mkdir(parents=True, exist_ok=True)

    # Save dimension tables first.
    ports_df = pd.DataFrame(PORTS, columns=["port_id", "port_name", "coast"])
    vessels_df = pd.DataFrame({
        "vessel_id": [f"V{i:05d}" for i in range(1, 5001)],
        "fleet_segment": rng.choice(FLEET_SEGMENTS, 5000, p=[0.62, 0.23, 0.15]),
    })
    species_df = pd.DataFrame(
        SPECIES,
        columns=["species_id", "species_name", "species_group",
                 "seasonality_weight", "base_price_eur_per_kg"]
    ).drop(columns=["seasonality_weight", "base_price_eur_per_kg"])
    zones_df = pd.DataFrame(FISHING_ZONES, columns=["fishing_zone_id", "fishing_zone"])

    ports_df.to_csv(DIM_DIR / "ports.csv", index=False)
    vessels_df.to_csv(DIM_DIR / "vessels.csv", index=False)
    species_df.to_csv(DIM_DIR / "species.csv", index=False)
    zones_df.to_csv(DIM_DIR / "fishing_zones.csv", index=False)

    # Generate dates between 2022-01-01 and 2025-12-31.
    start = np.datetime64("2022-01-01")
    end = np.datetime64("2026-01-01")
    day_offsets = rng.integers(0, int((end - start) / np.timedelta64(1, "D")),
                               size=VALID_ROWS)
    dates = start + day_offsets.astype("timedelta64[D]")
    months = pd.DatetimeIndex(dates).month.to_numpy()
    years = pd.DatetimeIndex(dates).year.to_numpy()

    # Seasonal species pattern: each species has preferred months.
    # These are invented modelling assumptions, not measured biological data.
    month_weights = np.array([
        [0.75, 0.70, 0.65, 0.70, 0.85, 1.00, 1.10, 1.15, 1.10, 1.00, 0.90, 0.80], # sardine
        [0.85, 0.90, 1.00, 1.10, 1.15, 1.05, 0.90, 0.80, 0.75, 0.80, 0.90, 0.95],
        [0.70, 0.75, 0.85, 1.00, 1.10, 1.15, 1.05, 0.95, 0.90, 0.85, 0.75, 0.70],
        [0.80, 0.85, 0.95, 1.05, 1.10, 1.05, 0.95, 0.90, 0.90, 0.95, 0.95, 0.90],
        [0.95, 0.95, 0.90, 0.85, 0.80, 0.75, 0.80, 0.90, 1.00, 1.10, 1.10, 1.00],
        [0.90, 0.90, 0.95, 1.00, 1.05, 1.00, 0.90, 0.85, 0.90, 1.00, 1.05, 1.00],
        [0.75, 0.80, 0.90, 1.00, 1.10, 1.15, 1.10, 1.00, 0.95, 0.90, 0.80, 0.75],
        [0.85, 0.90, 1.00, 1.05, 1.10, 1.05, 0.95, 0.90, 0.90, 0.95, 0.95, 0.90],
        [0.90, 0.95, 1.00, 1.05, 1.05, 1.00, 0.90, 0.85, 0.90, 0.95, 1.00, 0.95],
        [0.85, 0.90, 0.95, 1.00, 1.05, 1.10, 1.05, 0.95, 0.90, 0.90, 0.90, 0.85],
        [0.65, 0.65, 0.70, 0.80, 0.95, 1.10, 1.20, 1.20, 1.10, 0.95, 0.80, 0.70],
        [0.80, 0.85, 0.95, 1.05, 1.10, 1.05, 0.95, 0.90, 0.90, 0.95, 0.95, 0.85],
    ])
    species_ids = np.empty(VALID_ROWS, dtype=np.int32)
    for month in range(1, 13):
        idx = np.where(months == month)[0]
        weights = month_weights[:, month - 1].astype(float)
        weights /= weights.sum()
        species_ids[idx] = rng.choice(len(SPECIES), size=len(idx), p=weights)

    # Synthetic port distribution; south and east have more simulated landings.
    port_probs = np.array([0.04, 0.08, 0.07, 0.09, 0.10, 0.08,
                           0.09, 0.08, 0.12, 0.07, 0.09, 0.09])
    port_idx = rng.choice(len(PORTS), VALID_ROWS, p=port_probs)
    vessel_idx = rng.integers(0, len(vessels_df), VALID_ROWS)
    fleet = vessels_df["fleet_segment"].to_numpy()[vessel_idx]
    # Vectorised zone assignment keeps generation fast for one million rows.
    port_coasts = np.array([p[2] for p in PORTS], dtype=object)
    selected_coasts = port_coasts[port_idx]
    zone_idx = np.empty(VALID_ROWS, dtype=np.int32)
    north_mask = selected_coasts == "north"
    east_mask = selected_coasts == "east"
    south_mask = selected_coasts == "south"
    zone_idx[north_mask] = rng.choice(
        [0, 1, 2], size=north_mask.sum(), p=[0.45, 0.35, 0.20]
    )
    zone_idx[east_mask] = rng.choice(
        [2, 3, 4], size=east_mask.sum(), p=[0.25, 0.45, 0.30]
    )
    zone_idx[south_mask] = rng.choice(
        [3, 4, 5], size=south_mask.sum(), p=[0.15, 0.55, 0.30]
    )

    # Catch size varies by fleet and species. All values are simulated.
    fleet_multiplier = np.select(
        [fleet == "coastal", fleet == "trawler", fleet == "purse_seine"],
        [0.65, 1.25, 1.65]
    )
    species_multiplier = np.array([s[3] for s in SPECIES])[species_ids]
    catch_t = rng.lognormal(mean=-0.05, sigma=0.75, size=VALID_ROWS)
    catch_t *= fleet_multiplier * species_multiplier
    catch_t = np.clip(catch_t, 0.02, 25.0).round(3)

    base_prices = np.array([s[4] for s in SPECIES])[species_ids]
    price_per_kg = (base_prices * rng.lognormal(mean=0.0, sigma=0.16,
                                                size=VALID_ROWS)).clip(0.5, 80).round(2)
    value_eur = (catch_t * 1000 * price_per_kg).round(2)

    fishing_days = rng.uniform(0.25, 4.0, VALID_ROWS).round(2)
    juvenile_fraction = rng.beta(a=2.0, b=18.0, size=VALID_ROWS)
    # Some species have higher simulated juvenile proportions.
    juvenile_fraction *= np.where(np.isin(species_ids, [0, 1, 2]), 1.25, 1.0)
    juvenile_fraction = np.clip(juvenile_fraction, 0.0, 0.45)
    juvenile_catch_t = (catch_t * juvenile_fraction).round(4)

    facts = pd.DataFrame({
        "landing_id": [f"L{i:07d}" for i in range(1, VALID_ROWS + 1)],
        "landing_date": pd.to_datetime(dates).strftime("%Y-%m-%d"),
        "year": years,
        "month": months,
        "port_id": np.array(PORTS, dtype=object)[port_idx, 0],
        "port_name": np.array(PORTS, dtype=object)[port_idx, 1],
        "coast": np.array(PORTS, dtype=object)[port_idx, 2],
        "vessel_id": vessels_df["vessel_id"].to_numpy()[vessel_idx],
        "fleet_segment": fleet,
        "species_id": np.array(SPECIES, dtype=object)[species_ids, 0],
        "species_name": np.array(SPECIES, dtype=object)[species_ids, 1],
        "species_group": np.array(SPECIES, dtype=object)[species_ids, 2],
        "fishing_zone_id": np.array(FISHING_ZONES, dtype=object)[zone_idx, 0],
        "fishing_zone": np.array(FISHING_ZONES, dtype=object)[zone_idx, 1],
        "catch_t": catch_t,
        "value_eur": value_eur,
        "price_per_kg_eur": price_per_kg,
        "fishing_days": fishing_days,
        "juvenile_catch_t": juvenile_catch_t,
    })

    # Inject about 0.5% dirty rows. First matching rule in the Spark ELT
    # should classify these as rejected.
    dirty = facts.sample(n=DIRTY_ROWS, random_state=SEED).copy().reset_index(drop=True)
    dirty["landing_id"] = [f"D{i:06d}" for i in range(1, DIRTY_ROWS + 1)]
    dirty["landing_date"] = dirty["landing_date"].astype(object)
    dirty["catch_t"] = dirty["catch_t"].astype(object)
    dirty["port_id"] = dirty["port_id"].astype(object)

    per_type = DIRTY_ROWS // 4
    dirty.loc[0:per_type-1, "catch_t"] = ""                  # missing measure
    dirty.loc[per_type:2*per_type-1, "catch_t"] = -5.0      # impossible negative catch
    dirty.loc[2*per_type:3*per_type-1, "port_id"] = "P99"   # unknown dimension key
    dirty.loc[3*per_type:, "landing_date"] = "2035-99-99"   # invalid date

    staged = pd.concat([facts, dirty], ignore_index=True)
    staged = staged.sample(frac=1.0, random_state=SEED).reset_index(drop=True)
    output_file = RAW_DIR / "landings.csv"
    staged.to_csv(output_file, index=False)

    dirty_pct = DIRTY_ROWS / len(staged) * 100
    summary = (
        "HARBOURCATCH SYNTHETIC DATA GENERATION SUMMARY\n"
        "================================================\n"
        f"Random seed: {SEED}\n"
        "Source: 100% generated by this project; no external dataset used.\n"
        f"Valid generated fact rows: {VALID_ROWS:,}\n"
        f"Injected dirty rows: {DIRTY_ROWS:,}\n"
        f"Total staged rows: {len(staged):,}\n"
        f"Dirty-row percentage: {dirty_pct:.4f}%\n"
        f"Raw CSV size: {output_file.stat().st_size:,} bytes\n"
        "Date range of valid rows: 2022-01-01 to 2025-12-31\n"
        "Synthetic dimensions: 12 ports, 5,000 vessels, 12 species, 6 fishing zones.\n"
        "All vessel identifiers and landing records are fictitious.\n"
    )
    (BASE_DIR / "data" / "generation_summary.txt").write_text(summary, encoding="utf-8")

    print(summary)
    print("Dimension files created in:", DIM_DIR)
    print("Raw fact file created at:", output_file)


if __name__ == "__main__":
    main()
