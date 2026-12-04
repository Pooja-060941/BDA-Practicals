# MODULE 5 – APACHE SPARK AND PYSPARK PRACTICALS

## Overview

Module 5 contains four programs implemented using Apache Spark and PySpark:

1. Movie Review Analysis
2. Website Page Popularity Analysis
3. Fraud Detection using Apache Spark Structured Streaming
4. Search Engine Ranking using PageRank and TF-IDF

This README includes the aim, concepts, execution commands, and key details for all four programs.

---

## Requirements

- Ubuntu/Linux or Windows Subsystem for Linux (WSL)
- Python 3
- Java (the practical environment used Java 11)
- Apache Spark 3.5.6
- PySpark 3.5.6

### Activate the Spark environment

Run this command before executing the programs:

```bash
source ~/bigdata_practical/spark_practical/spark_env/bin/activate
```

Verify the installation:

```bash
spark-submit --version
python --version
```

> Use the existing Spark virtual environment for these practicals. Avoid mixing it with a different PySpark installation.

---

# PROGRAM 1 – MOVIE REVIEW ANALYSIS

## Aim

To analyse movie reviews and count the number of reviews for each sentiment using Apache Spark and PySpark.

## Concepts Used

- SparkSession
- Spark DataFrame
- `groupBy()`
- `count()`
- `orderBy()`

## Execution Steps

```bash
source ~/bigdata_practical/spark_practical/spark_env/bin/activate
cd ~/bigdata_practical/spark_practical/program1_movie_reviews
spark-submit movie_review_analysis.py
```

## Working

1. A SparkSession is created to start the Spark application.
2. Movie review records are loaded or created as a DataFrame.
3. Reviews are grouped according to their sentiment.
4. The number of reviews in each sentiment category is calculated.
5. The result is displayed.

## Expected Output

The program displays the count of reviews grouped by sentiment, such as Positive and Negative. Exact counts depend on the input dataset.

## Main Program File

`movie_review_analysis.py`

---

# PROGRAM 2 – WEBSITE PAGE POPULARITY ANALYSIS

## Aim

To identify popular website pages by counting visits to each page and displaying the top five pages.

## Concepts Used

- SparkSession
- Spark DataFrame
- `groupBy()`
- `count()`
- `orderBy()`
- `desc()`
- `limit()`

## Execution Steps

```bash
source ~/bigdata_practical/spark_practical/spark_env/bin/activate
cd ~/bigdata_practical/spark_practical/program2_page_popularity
spark-submit page_popularity.py
```

## Working

1. A SparkSession is created.
2. Website visit records are loaded or created as a DataFrame.
3. Records are grouped by page URL.
4. The number of visits to each page is counted.
5. Pages are sorted in descending order of visit count.
6. The top five popular pages are displayed.

## Expected Output

The output displays page URLs and their visit counts, sorted from the highest number of visits to the lowest, limited to five pages.

## Main Program File

`page_popularity.py`

---

# CASE STUDY 1 – FRAUD DETECTION USING APACHE SPARK STRUCTURED STREAMING

## Aim

To monitor transaction records and identify potentially suspicious activity when one card is used in more than one city within a 10-minute event-time window.

## Input Data

The program reads newline-delimited JSON transaction records from:

`stream_input/`

Each transaction record contains:

- `txn_id` – transaction identifier
- `card_id` – card identifier
- `amount` – transaction amount
- `city` – city where the transaction occurred
- `timestamp` – transaction event time in `yyyy-MM-dd HH:mm:ss` format

## Concepts Used

- Apache Spark Structured Streaming
- JSON file source
- Explicit schema
- Event-time processing
- 10-minute window aggregation
- `readStream`
- `writeStream`
- `to_timestamp()`
- `window()`
- `groupBy()`
- `collect_set()`
- `size()`
- Checkpointing

## Execution Steps

```bash
source ~/bigdata_practical/spark_practical/spark_env/bin/activate
cd ~/bigdata_practical/spark_practical/case1_fraud_detection
spark-submit fraud_stream.py
```

Stop the running streaming application using:

```text
Ctrl + C
```

## Working

1. A SparkSession is created.
2. A schema is defined for the transaction JSON records.
3. Spark Structured Streaming reads files from the `stream_input/` directory.
4. The transaction timestamp is converted into event-time format.
5. Transactions are grouped by card ID and 10-minute time window.
6. The program calculates the transaction count and collects distinct cities.
7. The number of distinct cities is calculated.
8. Groups with more than one distinct city are flagged as potentially suspicious.
9. Results are displayed in the console.

## Checkpoint and Reprocessing

Spark uses the `checkpoint_fraud/` directory to remember streaming progress and processed files.

If you intentionally want to reset the stream and process the same input file again, stop the application and run:

```bash
rm -rf checkpoint_fraud
spark-submit fraud_stream.py
```

Only delete the checkpoint when you want to reset the streaming progress.

## Important Note

Transactions from multiple cities within a 10-minute window are treated as a suspicious-activity indicator. This rule alone does not prove that fraud has occurred.

## Main Program and Input

- `fraud_stream.py` – streaming application
- `stream_input/transactions.json` – sample transaction records
- `checkpoint_fraud/` – checkpoint data generated by Spark

---

# CASE STUDY 2 – SEARCH ENGINE RANKING USING PAGERANK AND TF-IDF

## Aim

To rank a set of documents by combining link-based importance and relevance to a search query.

## Concepts Used

- Apache Spark
- PySpark
- PageRank
- Tokenization
- TF-IDF
- Text relevance
- Similarity calculation
- Weighted ranking score

## Ranking Formula

```text
Final Score = 0.6 × PageRank + 0.4 × TF-IDF
```

- **PageRank:** Represents the link-based importance of a document.
- **TF-IDF:** Represents the relevance of document terms to the search query.
- **Final Score:** Combines PageRank and TF-IDF using the weights shown above.

## Execution Steps

```bash
source ~/bigdata_practical/spark_practical/spark_env/bin/activate
cd ~/bigdata_practical/spark_practical/case2_search_engine
spark-submit search_engine_ranker.py
```

## Working

1. A collection of documents and their link relationships is prepared.
2. PageRank scores are calculated based on document links.
3. Document text is processed for search relevance.
4. Tokenization and TF-IDF are used to represent document terms.
5. Relevance to the search query is calculated.
6. PageRank and TF-IDF are combined using the weighted formula.
7. Documents are displayed according to their final ranking score.

## Expected Output

The program displays documents with their PageRank score, TF-IDF/relevance score, and combined final score, ranked by the final score.

## Main Program File

`search_engine_ranker.py`

---

# IMPORTANT APACHE SPARK AND PYSPARK CONCEPTS

| Concept / Function | Purpose |
|---|---|
| `SparkSession` | Entry point for creating a Spark application |
| DataFrame | Distributed data organized into named columns |
| `groupBy()` | Groups records based on one or more columns |
| `count()` | Counts records |
| `orderBy()` | Sorts the result |
| `desc()` | Specifies descending order |
| `limit()` | Restricts the number of output rows |
| `readStream` | Reads streaming data |
| `writeStream` | Writes streaming results |
| `to_timestamp()` | Converts a value into timestamp format |
| `window()` | Groups streaming records into time windows |
| `collect_set()` | Collects distinct values |
| `size()` | Returns the number of elements in a collection |
| PageRank | Estimates importance using link relationships |
| TF-IDF | Measures the importance of terms in documents |

## General Execution Notes

1. Open Ubuntu/WSL terminal.
2. Activate the Spark virtual environment.
3. Change to the required program directory.
4. Run the relevant Python file using `spark-submit`.
5. Check the output in the terminal.
6. For the streaming case study, stop the application with `Ctrl+C`.

## Module 5 Summary

| Program | Main Objective | Main Spark Concepts |
|---|---|---|
| Program 1: Movie Review Analysis | Count positive and negative reviews | DataFrame, `groupBy()`, `count()` |
| Program 2: Website Page Popularity | Find the five most visited pages | Aggregation, sorting, `limit()` |
| Case Study 1: Fraud Detection | Flag cards used in multiple cities within a time window | Structured Streaming, JSON, windowing |
| Case Study 2: Search Engine Ranking | Rank documents using links and text relevance | PageRank, TF-IDF |

---

**End of Module 5 README**
