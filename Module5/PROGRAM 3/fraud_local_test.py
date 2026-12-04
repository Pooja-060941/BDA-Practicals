from pyspark.sql import SparkSession
from datetime import datetime
from fraud_logic import build_alerts

spark = SparkSession.builder \
    .appName("LocalFraudDetection") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# Sample credit card transactions
transactions_data = [
    ("T1", "C1", 10000.0, 12.9716, 77.5946, datetime(2026, 11, 16, 10, 0)),
    ("T2", "C1", 12000.0, 19.0760, 72.8777, datetime(2026, 11, 16, 10, 2)),
    ("T3", "C1", 90000.0, 28.6139, 77.2090, datetime(2026, 11, 16, 10, 4)),
    ("T4", "C2", 5000.0, 12.9352, 77.6245, datetime(2026, 11, 16, 10, 1))
]

columns = [
    "txn_id", "card_id", "amount",
    "latitude", "longitude", "timestamp"
]

transactions = spark.createDataFrame(transactions_data, columns)

# Historical customer risk limits
risk_data = [
    ("C1", 50000.0),
    ("C2", 40000.0)
]

risk_profiles = spark.createDataFrame(
    risk_data, ["card_id", "risk_limit"]
)

print("TRANSACTION DATA")
transactions.show(truncate=False)

print("FRAUD DETECTION RESULTS")
alerts = build_alerts(transactions, risk_profiles)
alerts.show(truncate=False)

spark.stop()
