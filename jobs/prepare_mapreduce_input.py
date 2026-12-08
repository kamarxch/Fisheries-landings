
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

INPUT_PATH = "hdfs://namenode:9000/fisheries/clean/landings"
OUTPUT_PATH = "hdfs://namenode:9000/fisheries/mapreduce/input"

spark = (
    SparkSession.builder
    .appName("HarbourCatch-Prepare-MapReduce-Input")
    .getOrCreate()
)

try:
    print("Reading the clean Parquet dataset...")

    clean = spark.read.parquet(INPUT_PATH)

    # Use fixed decimal precision so Spark and Hadoop
    # aggregate exactly the same exported values.
    prepared = clean.select(
        F.col("catch_t").cast("decimal(20,6)").alias("catch_t"),
        F.col("value_eur").cast("decimal(20,2)").alias("value_eur")
    )

    # Independent reference totals for later reconciliation.
    reference = prepared.agg(
        F.count("*").alias("record_count"),
        F.sum("catch_t").alias("total_catch_t"),
        F.sum("value_eur").alias("total_value_eur")
    ).first()

    # Export two comma-separated numeric fields per record.
    output = prepared.select(
        F.concat_ws(
            ",",
            F.col("catch_t").cast("string"),
            F.col("value_eur").cast("string")
        ).alias("value")
    )

    print("Writing MapReduce input to HDFS...")
    output.write.mode("overwrite").text(OUTPUT_PATH)

    print("\nMAPREDUCE INPUT PREPARATION")
    print("--------------------------")
    print(f"Records       : {reference['record_count']:,}")
    print(f"Total catch   : {reference['total_catch_t']}")
    print(f"Total value   : {reference['total_value_eur']}")
    print(f"HDFS location : {OUTPUT_PATH}")
    print("\nSUCCESS: MapReduce input prepared.")

finally:
    spark.stop()
