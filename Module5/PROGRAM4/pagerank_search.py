
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.feature import Tokenizer, CountVectorizer, IDF
from pyspark.ml.linalg import Vectors
from pyspark.ml.functions import vector_to_array

spark = SparkSession.builder \
    .appName("IntelligentSearchEngine") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ------------------------------------------------
# MILESTONE 1: DOCUMENT INDEX AND GRAPH TOPOLOGY
# ------------------------------------------------

documents = [
    ("d1", "Master Services Agreement",
     "contract liability agreement legal services terms conditions"),

    ("d2", "Contract Law Guide",
     "contract law legal liability clauses and agreements"),

    ("d3", "Liability Research Paper",
     "liability legal research responsibility and damages"),

    ("d4", "Service Agreement Notes",
     "services agreement contract obligations and terms"),

    ("d5", "Legal Compliance Manual",
     "legal compliance regulations and contract rules"),

    ("d6", "Research Archive",
     "research documents and legal references"),

    ("d7", "Duplicate Contract Copy",
     "contract liability contract liability contract liability "
     "contract liability contract liability")
]

doc_df = spark.createDataFrame(
    documents, ["id", "title", "body"]
)

edges = [
    ("d1", "d2"),
    ("d1", "d3"),
    ("d1", "d4"),
    ("d2", "d1"),
    ("d2", "d3"),
    ("d3", "d1"),
    ("d3", "d5"),
    ("d4", "d1"),
    ("d4", "d5"),
    ("d5", "d1"),
    ("d5", "d6"),
    ("d6", "d1")
]

edge_df = spark.createDataFrame(edges, ["src", "dst"]) \
    .dropDuplicates()

vertices = doc_df.select(
    F.col("id").alias("id")
).distinct().cache()

N = vertices.count()

print("DOCUMENT INDEX")
doc_df.select("id", "title").show(truncate=False)

print("GRAPH EDGES")
edge_df.show()

# Calculate outgoing links
out_degree = edge_df.groupBy("src").agg(
    F.count("*").alias("degree")
)

# ------------------------------------------------
# MILESTONE 2: PAGERANK CALCULATION
# ------------------------------------------------

damping = 0.85
tolerance = 0.000001

ranks = vertices.withColumn(
    "rank", F.lit(1.0 / N)
).cache()

print("Starting PageRank calculation...")

for iteration in range(1, 101):

    dangling = ranks.join(
        out_degree,
        ranks.id == out_degree.src,
        "left"
    ).filter(
        F.col("degree").isNull()
    ).agg(
        F.sum("rank").alias("dangling_rank")
    ).first()["dangling_rank"] or 0.0

    contributions = ranks.join(
        out_degree,
        ranks.id == out_degree.src
    ).select(
        F.col("id").alias("src"),
        (F.col("rank") / F.col("degree")).alias("contribution")
    )

    incoming = edge_df.join(
        contributions, "src"
    ).groupBy("dst").agg(
        F.sum("contribution").alias("incoming")
    )

    new_ranks = vertices.join(
        incoming,
        vertices.id == incoming.dst,
        "left"
    ).select(
        vertices.id,
        (
            F.lit((1 - damping) / N)
            + F.lit(damping) * (
                F.coalesce(F.col("incoming"), F.lit(0.0))
                + F.lit(dangling / N)
            )
        ).alias("rank")
    ).localCheckpoint(eager=True)

    difference = ranks.alias("old").join(
        new_ranks.alias("new"),
        F.col("old.id") == F.col("new.id")
    ).agg(
        F.sum(
            F.abs(F.col("old.rank") - F.col("new.rank"))
        ).alias("diff")
    ).first()["diff"]

    ranks.unpersist()
    ranks = new_ranks

    if difference < tolerance:
        print("PageRank converged in", iteration, "iterations")
        break

print("PAGERANK RESULTS")
ranks.orderBy(F.desc("rank")).show(truncate=False)

# ------------------------------------------------
# MILESTONE 3: TF-IDF AND HYBRID SEARCH RANKING
# ------------------------------------------------

tokenizer = Tokenizer(
    inputCol="body",
    outputCol="words"
)

words_df = tokenizer.transform(doc_df)

vectorizer = CountVectorizer(
    inputCol="words",
    outputCol="tf",
    vocabSize=1000,
    minDF=1
)

cv_model = vectorizer.fit(words_df)
tf_df = cv_model.transform(words_df)

idf = IDF(
    inputCol="tf",
    outputCol="tfidf"
)

idf_model = idf.fit(tf_df)
tfidf_df = idf_model.transform(tf_df)

# Search query
query = "contract liability"
query_words = query.lower().split()

vocabulary = cv_model.vocabulary
query_vector = Vectors.sparse(
    len(vocabulary),
    [
        (vocabulary.index(word), 1.0)
        for word in query_words
        if word in vocabulary
    ],
    [1.0] * sum(1 for word in query_words if word in vocabulary)
)

query_df = spark.createDataFrame(
    [(query_vector,)], ["query_tf"]
)

query_weighted = idf_model.transform(
    query_df.withColumnRenamed("query_tf", "tf")
)

q_array = vector_to_array(
    query_weighted.select("tfidf").first()["tfidf"]
)

# Calculate cosine similarity using TF-IDF vectors
tfidf_df = tfidf_df.withColumn(
    "tf_array", vector_to_array("tfidf")
)

dot_product = sum(
    F.col("tf_array")[i] * F.lit(float(q_array[i]))
    for i in range(len(q_array))
)

doc_norm = F.sqrt(
    sum(
        F.col("tf_array")[i] * F.col("tf_array")[i]
        for i in range(len(q_array))
    )
)

query_norm = sum(x * x for x in q_array) ** 0.5

scored = tfidf_df.withColumn(
    "tfidf_score",
    F.when(
        doc_norm > 0,
        dot_product / (doc_norm * F.lit(query_norm))
    ).otherwise(0.0)
)

# Normalize TF-IDF and PageRank scores
tf_max = scored.agg(
    F.max("tfidf_score")
).first()[0] or 1.0

rank_max = ranks.agg(
    F.max("rank")
).first()[0] or 1.0

hybrid = scored.join(
    ranks, scored.id == ranks.id
).withColumn(
    "normalized_tfidf",
    F.col("tfidf_score") / F.lit(tf_max)
).withColumn(
    "normalized_pagerank",
    F.col("rank") / F.lit(rank_max)
).withColumn(
    "hybrid_score",
    0.6 * F.col("normalized_tfidf")
    + 0.4 * F.col("normalized_pagerank")
)

print("PageRank total =", ranks.agg(
    F.sum("rank")
).first()[0])

print("HYBRID RANKING FOR QUERY:", query)

hybrid.select(
    "id", "title", "tfidf_score",
    "rank", "hybrid_score"
).orderBy(
    F.desc("hybrid_score")
).show(truncate=False)

print("KEYWORD-ONLY RANKING")

scored.select(
    "id", "title", "tfidf_score"
).orderBy(
    F.desc("tfidf_score")
).show(truncate=False)

spark.stop()
