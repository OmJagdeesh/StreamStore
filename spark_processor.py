import os
os.environ["HADOOP_HOME"] = os.path.abspath("hadoop")
os.environ["PATH"] += os.pathsep + os.path.join(os.environ["HADOOP_HOME"], "bin")
import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType

KAFKA_BROKER = "localhost:9092"
RAW_TOPIC = "raw_trades"
AGG_TOPIC = "aggregated_trades"

# Schema of the JSON payload we get from Binance
schema = StructType([
    StructField("symbol", StringType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", DoubleType(), True),
    StructField("timestamp", LongType(), True)
])

spark = SparkSession.builder \
    .appName("CryptoTradeAggregator") \
    .master("local[*]") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

# Ensure Spark logs are not too noisy
spark.sparkContext.setLogLevel("WARN")

# Read stream from Kafka
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", RAW_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

# Parse JSON and cast timestamp to TimestampType
parsed_df = raw_df.select(
    F.from_json(F.col("value").cast("string"), schema).alias("data")
).select(
    "data.symbol",
    "data.price",
    "data.quantity",
    # Timestamp from binance is in milliseconds, convert to seconds
    F.to_timestamp(F.col("data.timestamp") / 1000).alias("trade_time")
)

# Windowed aggregation (e.g., 5-second window sliding every 5 seconds)
# We aggregate the average price and total volume
windowed_df = parsed_df \
    .withWatermark("trade_time", "5 seconds") \
    .groupBy(
        F.window(F.col("trade_time"), "5 seconds"),
        F.col("symbol")
    ) \
    .agg(
        F.avg("price").alias("avg_price"),
        F.sum("quantity").alias("total_volume")
    )

# Format for writing back to Kafka
# We need 'key' and 'value' columns. The 'value' will be a JSON string.
output_df = windowed_df.select(
    F.col("symbol").alias("key"),
    F.to_json(F.struct(
        F.col("window.end").alias("timestamp"),
        F.col("symbol"),
        F.col("avg_price"),
        F.col("total_volume")
    )).alias("value")
)

query = output_df.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("topic", AGG_TOPIC) \
    .option("checkpointLocation", "/tmp/spark-checkpoint") \
    .outputMode("update") \
    .start()

query.awaitTermination()
