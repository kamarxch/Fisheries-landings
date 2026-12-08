
import socket
import time

from pyspark.sql import SparkSession


def identify_executor(value):
    # Keep tasks alive briefly so both Workers can receive work.
    time.sleep(2)
    return (socket.gethostname(), value, value * value)


def main():
    spark = (
        SparkSession.builder
        .appName("Fisheries-Phase2-Cluster-Test")
        .master("spark://spark-master:7077")
        .config("spark.pyspark.python", "/opt/conda/bin/python")
        .getOrCreate()
    )

    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    print("\n========== SPARK CLUSTER TEST ==========")
    print("Spark version:", spark.version)
    print("Master:", sc.master)
    print("Default parallelism:", sc.defaultParallelism)

    results = (
        sc.parallelize(range(1, 9), 8)
        .map(identify_executor)
        .collect()
    )

    print("\n========== TASK RESULTS ==========")

    workers = set()

    for hostname, number, square in results:
        workers.add(hostname)
        print(
            f"Executor: {hostname} | "
            f"Number: {number} | "
            f"Square: {square}"
        )

    print("\n========== SUMMARY ==========")
    print("Tasks completed:", len(results))
    print("Distinct executor hosts:", len(workers))

    for worker in sorted(workers):
        print("Executor host:", worker)

    if len(results) == 8 and len(workers) >= 2:
        print("\nSUCCESS: Tasks executed on both Workers.")
    elif len(results) == 8:
        print("\nPARTIAL SUCCESS: Tasks completed, but only one Worker was observed.")
    else:
        print("\nFAILED: Not all tasks completed.")

    spark.stop()


if __name__ == "__main__":
    main()
