from pyspark.sql import SparkSession
from pyspark.sql.functions import count, desc

# Create Spark session
spark = SparkSession.builder \
    .appName("WebsitePagePopularity") \
    .getOrCreate()

# Create website page visit logs
data = [
    ("U01", "/home", "2026-11-01 09:00:05"),
    ("U02", "/products", "2026-11-01 09:01:10"),
    ("U03", "/home", "2026-11-01 09:02:45"),
    ("U01", "/cart", "2026-11-01 09:03:30"),
    ("U04", "/home", "2026-11-01 09:05:12"),
    ("U02", "/cart", "2026-11-01 09:06:40"),
    ("U05", "/products", "2026-11-01 09:07:55"),
    ("U03", "/login", "2026-11-01 09:08:20"),
    ("U06", "/home", "2026-11-01 09:10:03"),
    ("U04", "/products", "2026-11-01 09:11:47"),
    ("U01", "/home", "2026-11-01 09:12:30"),
    ("U02", "/products", "2026-11-01 09:13:15"),
    ("U03", "/cart", "2026-11-01 09:14:20"),
    ("U05", "/home", "2026-11-01 09:15:10"),
    ("U06", "/login", "2026-11-01 09:16:25"),
    ("U04", "/contact", "2026-11-01 09:17:40"),
    ("U01", "/products", "2026-11-01 09:18:55"),
    ("U02", "/home", "2026-11-01 09:20:05"),
    ("U03", "/contact", "2026-11-01 09:21:15"),
    ("U05", "/cart", "2026-11-01 09:22:30"),
    ("U06", "/about", "2026-11-01 09:23:45")
]

columns = ["user_id", "page", "visit_time"]

df = spark.createDataFrame(data, columns)

# Display page visit logs
print("=== Page visit log (first 10 rows) ===")
df.show(10, truncate=False)

# Count visits for each page
page_counts = df.groupBy("page") \
    .agg(count("*").alias("visits"))

# Sort by visits and display top 5 pages
print("=== Top 5 most visited pages ===")

page_counts.orderBy(desc("visits")) \
    .limit(5) \
    .show(truncate=False)

# Stop Spark session
spark.stop()
