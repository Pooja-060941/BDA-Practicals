from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, TimestampType
)

from fraud_logic import build_alerts


# Create Spark session
spark = SparkSession.builder \
    .appName("RealTimeFraudDetection") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.memory.offHeap.enabled", "true") \
    .config("spark.memory.offHeap.size", "128m") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# Define transaction schema
schema = StructType([
    StructField("txn_id", StringType(), True),
    StructField("card_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("timestamp", TimestampType(), True)
])


# Read transactions from Kafka
transactions = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "card-transactions") \
    .option("startingOffsets", "latest") \
    .load()


# Convert Kafka JSON messages into columns
parsed = transactions.select(
    F.from_json(
        F.col("value").cast("string"),
        schema
    ).alias("data")
).select("data.*")


# Add watermark for event-time processing
parsed = parsed.withWatermark("timestamp", "10 minutes")


# Historical customer risk profiles
risk_data = [
    ("C1", 50000.0),
    ("C2", 40000.0),
    ("C3", 50000.0)
]

risk_profiles = spark.createDataFrame(
    risk_data,
    ["card_id", "risk_limit"]
)


# Generate fraud alerts
alerts = build_alerts(parsed, risk_profiles)


# Convert alerts to Kafka JSON messages
output = alerts.select(
    F.to_json(
        F.struct(
            "card_id",
            "transaction_ids",
            "risk_score",
            "span_km"
        )
    ).alias("value")
)


# Write alerts to Kafka
query = output.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "fraud-alerts") \
    .option("checkpointLocation", "/tmp/fraud-checkpoint") \
    .trigger(processingTime="100 milliseconds") \
    .start()

query.awaitTermination()
