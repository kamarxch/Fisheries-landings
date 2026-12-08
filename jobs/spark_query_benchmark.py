import json
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CLEAN_PATH = "hdfs://namenode:9000/fisheries/clean/landings"
OUTPUT_DIR = "/data/benchmark"

os.makedirs(OUTPUT_DIR, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("HarbourCatch-Spark-Query-Benchmark")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    print("\n=== 1. READING CLEAN DATASET ===")

    df = spark.read.parquet(CLEAN_PATH)

    print("Number of partitions:", df.rdd.getNumPartitions())
    print("Schema:")
    df.printSchema()

    aggregation = (
        df.groupBy("year", "species_group")
        .agg(
            F.sum("catch_t").alias("total_catch_t"),
            F.sum("value_eur").alias("total_value_eur"),
            F.count("*").alias("landing_count"),
        )
    )

    print("\n=== 2. QUERY EXECUTION PLAN ===")

    plan_path = os.path.join(OUTPUT_DIR, "query_plan.txt")

    with open(plan_path, "w", encoding="utf-8") as file:
        file.write("LOGICAL AND PHYSICAL QUERY EXECUTION PLAN\n")
        file.write("=" * 60 + "\n")
        file.write(aggregation._jdf.queryExecution().toString())
        file.write("\n\nFORMATTED EXECUTION PLAN\n")
        file.write("=" * 60 + "\n")
        file.write(aggregation._jdf.queryExecution().toString())

    aggregation.explain(mode="formatted")

    print("\n=== 3. UNCACHED EXECUTION ===")

    start = time.perf_counter()
    uncached_result = aggregation.collect()
    uncached_time = time.perf_counter() - start

    print("Uncached execution time:", round(uncached_time, 3), "seconds")
    print("Aggregation groups:", len(uncached_result))

    print("\n=== 4. CACHED EXECUTION ===")

    df.cache()
    df.count()  # Materialize the cache before measuring.

    start = time.perf_counter()
    cached_result = (
        df.groupBy("year", "species_group")
        .agg(
            F.sum("catch_t").alias("total_catch_t"),
            F.sum("value_eur").alias("total_value_eur"),
            F.count("*").alias("landing_count"),
        )
        .collect()
    )
    cached_time = time.perf_counter() - start

    print("Cached execution time:", round(cached_time, 3), "seconds")
    print("Aggregation groups:", len(cached_result))

    print("\n=== 5. BENCHMARK SUMMARY ===")

    results = {
        "dataset": CLEAN_PATH,
        "uncached_execution_seconds": round(uncached_time, 3),
        "cached_execution_seconds": round(cached_time, 3),
        "uncached_groups": len(uncached_result),
        "cached_groups": len(cached_result),
        "partitions": df.rdd.getNumPartitions(),
        "cache_used": True,
    }

    if cached_time > 0:
        results["speedup_ratio"] = round(
            uncached_time / cached_time, 3
        )

    summary_path = os.path.join(OUTPUT_DIR, "benchmark_summary.json")

    with open(summary_path, "w", encoding="utf-8") as file:
        json.dump(results, file, indent=4)

    print(json.dumps(results, indent=4))
    print("\nSaved query plan:", plan_path)
    print("Saved benchmark summary:", summary_path)

    df.unpersist()

finally:
    spark.stop()
