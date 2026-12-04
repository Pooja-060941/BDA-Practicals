
from pyspark.sql import SparkSession

# Create Spark session
spark = SparkSession.builder \
    .appName("MovieReviewAnalysis") \
    .getOrCreate()

# Create movie review dataset
data = [
    (1, "Inception", "Brilliant story and stunning visuals", "Positive"),
    (2, "Titanic", "A moving and unforgettable romance", "Positive"),
    (3, "Avatar", "Visually amazing, loved every minute", "Positive"),
    (4, "Cats", "Confusing plot and poor acting", "Negative"),
    (5, "Gladiator", "Powerful performances and great action", "Positive"),
    (6, "Tenet", "Too complicated and hard to follow", "Negative"),
    (7, "Interstellar", "Emotional, ambitious and beautiful", "Positive"),
    (8, "Morbius", "Dull script and weak characters", "Negative"),
    (9, "Joker", "Dark, gripping and brilliantly acted", "Positive"),
    (10, "Dragonball Evolution", "Boring and a waste of time", "Negative")
]

columns = ["review_id", "movie", "review", "sentiment"]

df = spark.createDataFrame(data, columns)

# Display movie reviews
print("MOVIE REVIEW DATASET")
df.show(truncate=False)

# Count positive and negative reviews
print("REVIEW COUNT BY SENTIMENT")
df.groupBy("sentiment").count().show()

# Perform analysis using Spark SQL
df.createOrReplaceTempView("movie_reviews")

print("RESULT USING SPARK SQL")
spark.sql("""
    SELECT sentiment, COUNT(*) AS total_reviews
    FROM movie_reviews
    GROUP BY sentiment
    ORDER BY sentiment
""").show()

# Stop Spark session
spark.stop()
