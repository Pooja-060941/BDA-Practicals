from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from pyspark.sql.functions import udf
from itertools import combinations
from math import radians, sin, cos, asin, sqrt


# Calculate distance between two GPS locations
def haversine(lat1, lon1, lat2, lon2):
    earth_radius = 6371.0

    lat1, lon1 = radians(lat1), radians(lon1)
    lat2, lon2 = radians(lat2), radians(lon2)

    dlat = lat2 - lat1
    dlon = lon2 - lon1

    a = sin(dlat / 2)**2 + cos(lat1) * cos(lat2) * sin(dlon / 2)**2

    return 2 * earth_radius * asin(sqrt(a))


# Find the maximum distance between transaction locations
def calculate_span(locations):
    if not locations or len(locations) < 2:
        return 0.0

    max_distance = 0.0

    for p1, p2 in combinations(locations, 2):
        distance = haversine(
            p1["latitude"], p1["longitude"],
            p2["latitude"], p2["longitude"]
        )
        max_distance = max(max_distance, distance)

    return max_distance


span_udf = udf(calculate_span, DoubleType())


# Build fraud alerts
def build_alerts(transactions, risk_profiles):

    # Join transactions with customer risk profiles
    enriched = transactions.join(
        F.broadcast(risk_profiles),
        on="card_id",
        how="left"
    )

    # Create a 5-minute sliding window
    windowed = enriched.groupBy(
        F.window(F.col("timestamp"), "5 minutes", "1 minute"),
        F.col("card_id"),
        F.col("risk_limit")
    ).agg(
        F.count("*").alias("swipe_count"),
        F.max("amount").alias("max_amount"),
        F.collect_list(
            F.struct("latitude", "longitude")
        ).alias("locations"),
        F.collect_list("txn_id").alias("transaction_ids")
    )

    # Calculate geographical distance
    result = windowed.withColumn(
        "span_km",
        span_udf("locations")
    )

    # Calculate risk score
    result = result.withColumn(
        "risk_score",
        F.when(
            (F.col("swipe_count") >= 3) &
            (F.col("span_km") > 500),
            60
        ).otherwise(0)
        +
        F.when(
            F.col("max_amount") > F.col("risk_limit"),
            40
        ).otherwise(0)
    )

    # Select high-risk transactions
    alerts = result.filter(
        F.col("risk_score") >= 60
    )

    return alerts.select(
        "card_id",
        "transaction_ids",
        "risk_score",
        "span_km"
    )
