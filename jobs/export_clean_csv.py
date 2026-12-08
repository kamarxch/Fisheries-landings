from pyspark.sql import SparkSession

INPUT_PATH = "hdfs://namenode:9000/fisheries/clean/landings"
OUTPUT_PATH = "file:///data/clean/landings_csv"

spark = (
    SparkSession.builder
    .appName("HarbourCatch-Export-Clean-CSV")
    .getOrCreate()
)

try:
    df = spark.read.parquet(INPUT_PATH)

    print("Clean records:", df.count())

    (
        df.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(OUTPUT_PATH)
    )

    print("CSV export completed:", OUTPUT_PATH)

finally:
    spark.stop()
