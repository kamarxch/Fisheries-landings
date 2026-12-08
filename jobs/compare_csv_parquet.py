import json
import os
import time

from pyspark.sql import SparkSession

CSV_PATH = "file:///data/clean/landings_csv"
PARQUET_PATH = "hdfs://namenode:9000/fisheries/clean/landings"
OUTPUT_PATH = "/data/benchmark/format_comparison.json"

spark = (
    SparkSession.builder
    .appName("HarbourCatch-CSV-Parquet-Comparison")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    print("\n=== CSV READ BENCHMARK ===")

    start = time.perf_counter()

    csv_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(CSV_PATH)
    )

    csv_count = csv_df.count()
    csv_time = time.perf_counter() - start

    print("CSV records:", csv_count)
    print("CSV read-and-count time:", round(csv_time, 3), "seconds")

    print("\n=== PARQUET READ BENCHMARK ===")

    start = time.perf_counter()

    parquet_df = spark.read.parquet(PARQUET_PATH)
    parquet_count = parquet_df.count()
    parquet_time = time.perf_counter() - start

    print("Parquet records:", parquet_count)
    print("Parquet read-and-count time:", round(parquet_time, 3), "seconds")

    if csv_count != parquet_count:
        raise ValueError("Record counts do not match!")

    results = {
        "csv_records": csv_count,
        "parquet_records": parquet_count,
        "csv_read_seconds": round(csv_time, 3),
        "parquet_read_seconds": round(parquet_time, 3),
        "record_counts_match": True,
    }

    if parquet_time > 0:
        results["csv_to_parquet_speed_ratio"] = round(
            csv_time / parquet_time, 3
        )

    os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)

    with open(OUTPUT_PATH, "w", encoding="utf-8") as file:
        json.dump(results, file, indent=4)

    print("\n=== COMPARISON SUMMARY ===")
    print(json.dumps(results, indent=4))
    print("Saved:", OUTPUT_PATH)

finally:
    spark.stop()
