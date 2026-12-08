
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DecimalType,
)

CLEAN_PATH = "hdfs://namenode:9000/fisheries/clean/landings"

MAPREDUCE_PATH = (
    "hdfs://namenode:9000/fisheries/mapreduce/output"
)

GOLD_PATH = (
    "hdfs://namenode:9000/fisheries/gold/"
    "spark_mapreduce_reconciliation"
)

spark = (
    SparkSession.builder
    .appName("HarbourCatch-Spark-MapReduce-Reconciliation")
    .getOrCreate()
)

try:
    print("Calculating Spark reference totals...")

    clean = spark.read.parquet(CLEAN_PATH)

    reference = clean.agg(
        F.count("*").alias("record_count"),
        F.sum(
            F.col("catch_t").cast("decimal(20,6)")
        ).alias("total_catch_t"),
        F.sum(
            F.col("value_eur").cast("decimal(20,2)")
        ).alias("total_value_eur"),
    ).first()

    spark_totals = {
        "record_count": Decimal(reference["record_count"]),
        "total_catch_t": reference["total_catch_t"],
        "total_value_eur": reference["total_value_eur"],
    }

    print("Reading Hadoop MapReduce output...")

    output = spark.read.text(MAPREDUCE_PATH).collect()

    mapreduce_totals = {}

    for row in output:
        key, value = row["value"].split("\t", 1)
        mapreduce_totals[key] = Decimal(value)

    schema = StructType([
        StructField("metric", StringType(), False),
        StructField("spark_total", DecimalType(30, 6), False),
        StructField("mapreduce_total", DecimalType(30, 6), False),
    ])

    metrics = [
        ("record_count", "record_count"),
        ("total_catch_t", "total_catch_t"),
        ("total_value_eur", "total_value_eur"),
    ]

    rows = []

    for metric, key in metrics:
        spark_value = spark_totals[key]
        mapreduce_value = mapreduce_totals[key]

        rows.append((
            metric,
            spark_value,
            mapreduce_value,
        ))

        print(
            f"{metric}: Spark={spark_value}, "
            f"MapReduce={mapreduce_value}"
        )

        if spark_value != mapreduce_value:
            raise ValueError(
                f"Reconciliation failed for {metric}"
            )

    reconciliation = spark.createDataFrame(
        rows,
        schema=schema,
    )

    reconciliation.write.mode("overwrite").parquet(GOLD_PATH)

    print("\nRECONCILIATION RESULTS")
    print("----------------------")
    print("Metrics compared:", len(rows))
    print("Matching metrics:", len(rows))
    print("Status: PASS")
    print("Gold location:", GOLD_PATH)

finally:
    spark.stop()
