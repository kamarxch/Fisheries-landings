from pyspark.sql import SparkSession
from pyspark.sql import functions as F

CLEAN_PATH = "hdfs://namenode:9000/fisheries/clean/landings"
REJECTS_PATH = "hdfs://namenode:9000/fisheries/rejects/landings"
OUTPUT_PATH = "hdfs://namenode:9000/fisheries/gold/data_quality_summary"

spark = (
    SparkSession.builder
    .appName("HarbourCatch-Data-Quality-Summary")
    .getOrCreate()
)

try:
    print("Reading clean and rejected Parquet datasets...")

    clean = spark.read.parquet(CLEAN_PATH)
    rejects = spark.read.parquet(REJECTS_PATH)

    loaded_count = clean.count()
    rejected_count = rejects.count()
    staged_count = loaded_count + rejected_count

    if rejected_count > 0:
        reasons = (
            rejects
            .groupBy("reject_reason")
            .agg(F.count("*").alias("rejection_count"))
            .withColumnRenamed("reject_reason", "rejection_reason")
        )
    else:
        reasons = spark.createDataFrame(
            [],
            "rejection_reason STRING, rejection_count LONG"
        )

    summary = (
        reasons
        .withColumn("staged_records", F.lit(staged_count).cast("long"))
        .withColumn("loaded_records", F.lit(loaded_count).cast("long"))
        .withColumn("rejected_records", F.lit(rejected_count).cast("long"))
        .withColumn("processing_timestamp", F.current_timestamp())
        .select(
            "staged_records",
            "loaded_records",
            "rejected_records",
            "rejection_reason",
            "rejection_count",
            "processing_timestamp"
        )
    )

    reason_total = (
        reasons.agg(F.sum("rejection_count").alias("total"))
        .first()["total"]
    )
    reason_total = reason_total or 0

    print("\nDATA QUALITY RECONCILIATION")
    print("--------------------------")
    print(f"Staged records  : {staged_count:,}")
    print(f"Loaded records  : {loaded_count:,}")
    print(f"Rejected records: {rejected_count:,}")
    print(f"Reason total    : {reason_total:,}")

    if staged_count != loaded_count + rejected_count:
        raise RuntimeError("Data quality reconciliation failed.")

    if reason_total != rejected_count:
        raise RuntimeError("Rejection reason counts do not match rejected total.")

    print("\nREJECTION BREAKDOWN")
    summary.select("rejection_reason", "rejection_count").show(truncate=False)

    print(f"Writing Gold summary to {OUTPUT_PATH}...")
    summary.write.mode("overwrite").parquet(OUTPUT_PATH)

    print("DATA QUALITY SUMMARY CREATED SUCCESSFULLY.")

finally:
    spark.stop()
