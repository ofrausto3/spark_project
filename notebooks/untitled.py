from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
for t in ["customers","products","orders"]:
    print(t, spark.read.parquet(f"/notebooks/data/{t}").count())
