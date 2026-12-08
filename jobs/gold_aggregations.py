from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CLEAN_PATH = "hdfs://namenode:9000/fisheries/clean/landings"
GOLD_ROOT = "hdfs://namenode:9000/fisheries/gold"

spark = (
    SparkSession.builder
    .appName("HarbourCatch-Gold-Aggregations")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

def create_aggregate(df, dimensions):
    result = (
        df.groupBy(*dimensions)
        .agg(
            F.sum("catch_t").alias("catch_t"),
            F.sum("value_eur").alias("value_eur"),
            F.sum("fishing_days").alias("fishing_days"),
            F.sum("juvenile_catch_t").alias("juvenile_catch_t"),
            F.count("*").alias("landing_count")
        )
    )

    result = (
        result
        .withColumn(
            "weighted_price_per_kg_eur",
            F.when(
                F.col("catch_t") > 0,
                F.col("value_eur") / (F.col("catch_t") * 1000)
            )
        )
        .withColumn(
            "catch_per_fishing_day_t",
            F.when(
                F.col("fishing_days") > 0,
                F.col("catch_t") / F.col("fishing_days")
            )
        )
        .withColumn(
            "juvenile_share_pct",
            F.when(
                F.col("catch_t") > 0,
                F.col("juvenile_catch_t") / F.col("catch_t") * 100
            )
        )
    )

    return result


print("Reading clean Parquet data from HDFS...")
clean = spark.read.parquet(CLEAN_PATH)

print("Creating monthly landings aggregate...")
monthly = create_aggregate(
    clean,
    [
        "year", "month",
        "port_id", "port_name", "coast",
        "species_id", "species_name", "species_group"
    ]
)

print("Creating port summary...")
ports = create_aggregate(
    clean,
    ["year", "port_id", "port_name", "coast"]
)

print("Creating species summary...")
species = create_aggregate(
    clean,
    ["year", "species_id", "species_name", "species_group"]
)

datasets = [
    ("landings_monthly", monthly),
    ("port_summary", ports),
    ("species_summary", species)
]

print("\nWRITING GOLD DATASETS")
print("---------------------")

for name, dataset in datasets:
    output_path = f"{GOLD_ROOT}/{name}"

    (
        dataset
        .repartition(4)
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(output_path)
    )

    print(f"\nDataset: {name}")
    print(f"Output: {output_path}")
    print(f"Aggregated rows: {dataset.count():,}")

    totals = dataset.agg(
        F.sum("catch_t").alias("total_catch_t"),
        F.sum("value_eur").alias("total_value_eur"),
        F.sum("landing_count").alias("landing_count")
    ).first()

    print(f"Total catch (tonnes): {totals['total_catch_t']:,.3f}")
    print(f"Total value (EUR): {totals['total_value_eur']:,.2f}")
    print(f"Landing count: {totals['landing_count']:,}")

print("\nGOLD AGGREGATION COMPLETED SUCCESSFULLY.")

spark.stop()
