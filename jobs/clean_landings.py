from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

# ------------------------------------------------------------
# HARBOURCATCH - PHASE 3: CLEANING AND VALIDATION
# ------------------------------------------------------------

# Input files mounted inside the Spark containers.
BASE = "/data"
RAW_PATH = f"file://{BASE}/raw/landings.csv"
PORTS_PATH = f"file://{BASE}/dimensions/ports.csv"

# Output datasets stored in HDFS.
HDFS_BASE = "hdfs://namenode:9000/fisheries"
CLEAN_PATH = f"{HDFS_BASE}/clean/landings"
REJECTS_PATH = f"{HDFS_BASE}/rejects/landings"

spark = (
    SparkSession.builder
    .appName("HarbourCatch-ELT-Cleaning")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    # 1. Define the raw CSV schema explicitly.
    schema = StructType([
        StructField("landing_id", StringType(), True),
        StructField("landing_date", StringType(), True),
        StructField("year", IntegerType(), True),
        StructField("month", IntegerType(), True),
        StructField("port_id", StringType(), True),
        StructField("port_name", StringType(), True),
        StructField("coast", StringType(), True),
        StructField("vessel_id", StringType(), True),
        StructField("fleet_segment", StringType(), True),
        StructField("species_id", StringType(), True),
        StructField("species_name", StringType(), True),
        StructField("species_group", StringType(), True),
        StructField("fishing_zone_id", StringType(), True),
        StructField("fishing_zone", StringType(), True),
        StructField("catch_t", DoubleType(), True),
        StructField("value_eur", DoubleType(), True),
        StructField("price_per_kg_eur", DoubleType(), True),
        StructField("fishing_days", DoubleType(), True),
        StructField("juvenile_catch_t", DoubleType(), True),
    ])

    print("Reading raw landing records...")

    raw = (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(RAW_PATH)
    )

    # 2. Read the small ports dimension.
    ports = (
        spark.read
        .option("header", True)
        .csv(PORTS_PATH)
        .select("port_id")
        .where(F.col("port_id").isNotNull())
        .distinct()
    )

    valid_port_ids = [
        row["port_id"] for row in ports.collect()
    ]

    if not valid_port_ids:
        raise RuntimeError("No valid port IDs were found in ports.csv")

    print(f"Valid port IDs loaded: {len(valid_port_ids)}")

    # 3. Parse dates safely.
    # try_cast returns NULL for invalid dates instead of stopping the job.
    parsed = raw.withColumn(
        "landing_date_parsed",
        F.expr("try_cast(landing_date AS DATE)")
    )

    # 4. Define data-quality validation rules.
    missing_required = (
        F.col("landing_id").isNull()
        | (F.trim(F.col("landing_id")) == "")
        | F.col("landing_date").isNull()
        | (F.trim(F.col("landing_date")) == "")
        | F.col("year").isNull()
        | F.col("month").isNull()
        | F.col("port_id").isNull()
        | F.col("catch_t").isNull()
        | F.col("value_eur").isNull()
        | F.col("price_per_kg_eur").isNull()
        | F.col("fishing_days").isNull()
        | F.col("juvenile_catch_t").isNull()
    )

    invalid_date = F.col("landing_date_parsed").isNull()

    unknown_port = ~F.col("port_id").isin(valid_port_ids)

    invalid_year_month = (
        (F.year("landing_date_parsed") != F.col("year"))
        | (F.month("landing_date_parsed") != F.col("month"))
    )

    # 5. Assign one rejection reason per record.
    # The first matching rule wins, making classification reproducible.
    classified = parsed.withColumn(
        "reject_reason",
        F.when(missing_required, "missing_required_value")
         .when(invalid_date, "invalid_date")
         .when(unknown_port, "unknown_port")
         .when(invalid_year_month, "year_month_mismatch")
         .when(F.col("catch_t") < 0, "negative_catch")
         .when(F.col("value_eur") < 0, "negative_value")
         .when(F.col("price_per_kg_eur") < 0, "negative_price")
         .when(F.col("fishing_days") <= 0, "invalid_fishing_days")
         .when(
             (F.col("juvenile_catch_t") < 0)
             | (F.col("juvenile_catch_t") > F.col("catch_t")),
             "invalid_juvenile_catch"
         )
         .otherwise(F.lit(None).cast("string"))
    )

    # 6. Separate accepted and rejected records.
    clean = (
        classified
        .where(F.col("reject_reason").isNull())
        .drop("reject_reason", "landing_date_parsed")
        .withColumn(
            "landing_date",
            F.to_date(F.col("landing_date"), "yyyy-MM-dd")
        )
    )

    rejects = classified.where(F.col("reject_reason").isNotNull())

    # 7. Count records and verify reconciliation before writing.
    staged_count = raw.count()
    clean_count = clean.count()
    rejected_count = rejects.count()

    print("\nHARBOURCATCH ELT RECONCILIATION")
    print("--------------------------------")
    print(f"Staged rows       : {staged_count:,}")
    print(f"Clean rows        : {clean_count:,}")
    print(f"Rejected rows     : {rejected_count:,}")
    print(f"Clean + rejected  : {clean_count + rejected_count:,}")

    reconciliation_ok = (
        staged_count == clean_count + rejected_count
    )

    print(f"Reconciliation    : {'PASS' if reconciliation_ok else 'FAIL'}")

    if not reconciliation_ok:
        raise RuntimeError(
            "Reconciliation failed: staged rows do not equal clean + rejected."
        )

    # 8. Display rejection counts by reason.
    print("\nREJECTION REASONS")
    print("-----------------")

    (
        rejects
        .groupBy("reject_reason")
        .count()
        .orderBy("reject_reason")
        .show(truncate=False)
    )

    # 9. Write outputs to HDFS in Parquet format.
    print("\nWriting clean records to HDFS...")
    clean.write.mode("overwrite").parquet(CLEAN_PATH)

    print("Writing rejected records to HDFS...")
    rejects.write.mode("overwrite").parquet(REJECTS_PATH)

    print("\nOUTPUT LOCATIONS")
    print("----------------")
    print(f"Clean data : {CLEAN_PATH}")
    print(f"Rejects    : {REJECTS_PATH}")
    print("\nPHASE 3 CLEANING STEP COMPLETED SUCCESSFULLY.")

finally:
    spark.stop()


