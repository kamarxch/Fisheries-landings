from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Fisheries-HDFS-Integration-Test").getOrCreate()
sc = spark.sparkContext

path = "hdfs://namenode:9000/tmp/fisheries-phase2-test/fisheries_test.txt"

print("\n========== SPARK HDFS TEST ==========")
print("HDFS path:", path)

lines = sc.textFile(path)

print("Number of lines:", lines.count())
print("File contents:", lines.collect())

spark.stop()
