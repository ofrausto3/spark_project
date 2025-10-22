from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, LongType, IntegerType, DoubleType, StringType
from pyspark.sql.functions import window, col, sum as ssum, to_timestamp

spark = SparkSession.builder.appName("OrdersStreamingPipeline").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = (StructType()
    .add("order_id", LongType())
    .add("customer_id", LongType())
    .add("product_id", LongType())
    .add("quantity", IntegerType())
    .add("total_amount", DoubleType())
    .add("event_time", StringType())
)
raw = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 1)
       .json("/notebooks/stream/input/orders"))
events = raw.withColumn("event_time", to_timestamp(col("event_time")))

kpi = (events
    .withWatermark("event_time", "20 seconds")   # was 10 minutes
    .groupBy(window(col("event_time"), "10 seconds"))   # was 1 minute
    .agg(ssum("total_amount").alias("revenue_per_window"),
         ssum("quantity").alias("units_per_window")))

q1 = (kpi.writeStream.outputMode("update").format("console")
    .option("truncate","false")
    .option("checkpointLocation","/notebooks/stream/checkpoints/kpi_console_10s").start())

q2 = (kpi.writeStream.outputMode("append").format("parquet")
    .option("path","/notebooks/stream/output/kpi_10s")
    .option("checkpointLocation","/notebooks/stream/checkpoints/kpi_10s").start())

q1.awaitTermination(); q2.awaitTermination()
