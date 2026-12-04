# MODULE 4 – BIG DATA ANALYTICS

This README contains all four Module 4 programs/projects in one place. It is intended as the main documentation file for the Module 4 GitHub repository.

## Contents

1. [Program 1 – Employee Salary Analysis using Apache Hive](#1-program-1--employee-salary-analysis-using-apache-hive)
2. [Program 2 – Sales Data Processing using Apache Pig](#2-program-2--sales-data-processing-using-apache-pig)
3. [Project 1 – High-Volume Financial Clickstream ETL Pipeline](#3-project-1--high-volume-financial-clickstream-etl-pipeline)
4. [Project 2 – Enterprise Retail Data Warehouse and BI Platform](#4-project-2--enterprise-retail-data-warehouse-and-bi-platform)

---

## Module Overview

Module 4 demonstrates big-data processing using Apache Hadoop, HDFS, Apache Hive, and Apache Pig. It includes two practical programs and two larger project case studies.

### Technologies

- **Apache Hadoop / HDFS:** Distributed storage for input and output data.
- **Apache Hive:** SQL-like querying and data warehousing on Hadoop.
- **Apache Pig:** Data-flow scripting for ETL and data processing.
- **Java UDF:** Custom processing logic used in the clickstream project.
- **ORC:** Columnar storage format used in the retail warehouse project.
- **Beeline / HiveServer2:** SQL access to Hive; JDBC can connect BI tools.

### Prerequisites

- A working Hadoop installation with HDFS running.
- Apache Hive configured to use the Hadoop environment.
- Apache Pig configured and able to access HDFS.
- Java/JDK for compiling the Java UDF in Project 1.
- Input datasets in the formats described in each section.

> **Environment note:** Commands below are examples for a Linux/Ubuntu Hadoop environment. Replace `/user/<your-username>/...` with your HDFS home path. Confirm your Hadoop, Hive, and Pig versions and configuration before execution.

---

# 1. Program 1 – Employee Salary Analysis using Apache Hive

## Aim

Create an Employee table in Hive, insert employee records, and display employees whose salary is greater than ₹50,000.

## Concepts

- Hive database and table creation
- `INSERT` statements
- `SELECT` query
- `WHERE` filtering condition

## Execution

Open the Hive CLI or Beeline session using the command configured for your installation. Then execute:

```sql
CREATE DATABASE IF NOT EXISTS module4_db;
USE module4_db;

CREATE TABLE IF NOT EXISTS Employee (
    emp_id INT,
    emp_name STRING,
    department STRING,
    salary DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE;

INSERT INTO Employee VALUES
(101, 'Asha', 'IT', 65000),
(102, 'Ravi', 'HR', 45000),
(103, 'Meena', 'Finance', 72000),
(104, 'Kiran', 'Sales', 50000),
(105, 'Divya', 'IT', 58000);

SELECT * FROM Employee;

SELECT emp_id, emp_name, department, salary
FROM Employee
WHERE salary > 50000;
```

## Expected result

The final query returns employees with salaries strictly greater than ₹50,000. In the sample records, Asha, Meena, and Divya qualify. Ravi and Kiran do not; Kiran's salary is exactly ₹50,000.

## Key points for viva

- **Hive:** A data warehouse system that provides an SQL-like language for querying data stored in Hadoop.
- **Table:** Defines the structure used to interpret the stored records.
- **`WHERE`:** Filters rows based on a condition.
- **`>` vs `>=`:** `salary > 50000` excludes an employee earning exactly ₹50,000.

---

# 2. Program 2 – Sales Data Processing using Apache Pig

## Aim

Load a supermarket sales dataset using Apache Pig, filter records where sales exceed ₹10,000, and display the filtered records.

## Concepts

- Loading data from HDFS
- Defining a schema
- Filtering records
- Displaying results with `DUMP`
- Saving results with `STORE`

## Sample input

Create a CSV file named `sales.csv` with fields in this order: transaction ID, product, quantity, unit price, and sales amount.

```csv
1,Rice,10,1200,12000
2,Soap,20,100,2000
3,Oil,15,800,12000
4,Sugar,8,500,4000
5,Flour,12,950,11400
```

## HDFS setup

```bash
hdfs dfs -mkdir -p /user/<your-username>/module4/sales/input
hdfs dfs -put -f sales.csv /user/<your-username>/module4/sales/input/
hdfs dfs -ls /user/<your-username>/module4/sales/input
```

## Pig script

Save the following as `sales_analysis.pig`:

```pig
sales_data = LOAD '/user/<your-username>/module4/sales/input/sales.csv'
USING PigStorage(',')
AS (transaction_id:int, product:chararray, quantity:int,
    unit_price:double, sales:double);

high_sales = FILTER sales_data BY sales > 10000;

DUMP high_sales;

STORE high_sales
INTO '/user/<your-username>/module4/sales/output'
USING PigStorage(',');
```

Run the script:

```bash
pig -x mapreduce sales_analysis.pig
```

If your environment uses a different execution mode, use the mode configured for your Pig installation.

## Expected result

The filtered output contains transactions with sales greater than ₹10,000. In the sample data, Rice (₹12,000), Oil (₹12,000), and Flour (₹11,400) qualify.

To inspect the stored output:

```bash
hdfs dfs -ls /user/<your-username>/module4/sales/output
hdfs dfs -cat /user/<your-username>/module4/sales/output/part-*
```

## Key points for viva

- **Pig:** A high-level data-flow platform for processing large datasets on Hadoop.
- **`LOAD`:** Reads input data.
- **`FILTER`:** Selects records satisfying a condition.
- **`DUMP`:** Displays the relation output.
- **`STORE`:** Writes a relation to a location.

---

# 3. Project 1 – High-Volume Financial Clickstream ETL Pipeline

## Aim

Build an ETL workflow using Apache Pig and Hadoop HDFS to ingest web-server clickstream logs, parse useful fields, validate records, filter successful requests and bot traffic, mask client IP addresses, and store sanitized output in HDFS.

## Workflow

1. **Ingest:** Place raw web-server logs in HDFS.
2. **Parse:** Extract IP address, timestamp, HTTP method, request URL, status code, and user-agent string.
3. **Validate:** Identify incomplete or malformed records and exclude invalid records from the clean output.
4. **Filter:** Retain successful HTTP 2xx responses and remove records identified as bot traffic.
5. **Mask:** Apply a Java User Defined Function (UDF) to hash or mask the client IP.
6. **Store:** Save the sanitized clickstream records in an HDFS output directory.

## Example log format

The following is an illustrative Apache-style access log:

```text
192.0.2.10 - - [04/Dec/2026:10:15:30 +0530] "GET /products/item1 HTTP/1.1" 200 1234 "Mozilla/5.0"
192.0.2.11 - - [04/Dec/2026:10:16:05 +0530] "GET /checkout HTTP/1.1" 404 532 "Mozilla/5.0"
```

The actual parsing expression must match the exact log format in your input file.

## HDFS setup

```bash
hdfs dfs -mkdir -p /user/<your-username>/clickstream/input
hdfs dfs -put -f access.log /user/<your-username>/clickstream/input/
hdfs dfs -ls /user/<your-username>/clickstream/input
```

## Pig ETL logic – outline

The following is a workflow outline. The regular expression and bot-identification condition must be adapted to the exact log format and project implementation.

```pig
raw_logs = LOAD '/user/<your-username>/clickstream/input/access.log'
USING TextLoader() AS (line:chararray);

/*
Parse each raw line into:
ip, timestamp, method, request_url, status_code, user_agent.

Use a REGEX_EXTRACT-based expression or a tested parser
that matches the input log format.
*/

parsed_logs = /* apply the log parser to raw_logs */;

/* Keep records with all required fields populated. */
valid_logs = FILTER parsed_logs BY
    ip IS NOT NULL AND
    timestamp IS NOT NULL AND
    method IS NOT NULL AND
    request_url IS NOT NULL AND
    status_code IS NOT NULL AND
    user_agent IS NOT NULL;

/* Retain successful HTTP 2xx responses. */
successful_logs = FILTER valid_logs BY
    status_code >= 200 AND status_code < 300;

/* Exclude known bot user-agent signatures. */
human_logs = FILTER successful_logs BY
    NOT (user_agent MATCHES '.*(?i)(bot|crawler|spider).*');

/* Apply the Java IP-masking UDF after registering its JAR. */
sanitized_logs = FOREACH human_logs GENERATE
    IpMask(ip) AS masked_ip,
    timestamp, method, request_url, status_code, user_agent;

STORE sanitized_logs
INTO '/user/<your-username>/clickstream/output'
USING PigStorage(',');
```

> **Important:** `IpMask` above is a placeholder name for the Java UDF that must be implemented, packaged into a JAR, registered with Pig, and invoked using the correct class/function name. The parsing and bot-filtering expressions are also illustrative; test them against the actual log format before running the complete script.

## Inspect output

```bash
hdfs dfs -ls -R /user/<your-username>/clickstream/output
hdfs dfs -cat /user/<your-username>/clickstream/output/part-*
```

## Expected outcome

The output should contain parsed, valid, successful, non-bot requests with the client IP replaced by a masked or hashed value.

## Key points for viva

- **ETL:** Extract, Transform, Load.
- **Schema-on-read:** Interpret the structure of data when it is read rather than requiring a fixed schema at ingestion.
- **HTTP 2xx:** Status-code class indicating successful requests.
- **UDF:** User Defined Function; custom code that extends Pig's built-in processing.
- **IP hashing:** Replaces the original IP with a derived value. A plain hash is pseudonymization, not guaranteed anonymization; use an appropriate keyed method and security controls when required.
- **Scale:** A small sample demonstrates the logic, but does not by itself prove terabyte-scale performance.

---

# 4. Project 2 – Enterprise Retail Data Warehouse and BI Platform

## Aim

Design a Hive-based retail data warehouse on Hadoop HDFS using ORC columnar storage, compression, partitioning, bucketing, complex data types, and analytical queries. HiveServer2/Beeline JDBC can provide access to BI tools such as Tableau or Power BI.

## Main components

- **Staging:** Load raw retail transaction data from CSV.
- **Warehouse:** Store cleaned data in ORC format.
- **Partitioning:** Organize data by transaction year and month.
- **Bucketing:** Distribute records by product category.
- **Complex types:** Represent nested transaction items using `ARRAY<STRUCT<...>>`.
- **Analytics:** Query product-line performance, monthly revenue, and regional sales measures.
- **BI connectivity:** Connect external BI tools through HiveServer2 JDBC.

## Example HiveQL – database and staging table

Adapt the column names and data types to match the supplied retail dataset.

```sql
CREATE DATABASE IF NOT EXISTS retail_warehouse;
USE retail_warehouse;

CREATE TABLE IF NOT EXISTS retail_staging (
    transaction_id STRING,
    transaction_date STRING,
    region STRING,
    product_category STRING,
    product_line STRING,
    quantity INT,
    unit_price DOUBLE,
    revenue DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE;
```

Load a local CSV file into the staging table (run from the Hive client):

```sql
LOAD DATA LOCAL INPATH '/path/to/retail_sales.csv'
INTO TABLE retail_staging;
```

## Example partitioned ORC warehouse table

```sql
CREATE TABLE IF NOT EXISTS retail_sales_orc (
    transaction_id STRING,
    transaction_date STRING,
    region STRING,
    product_category STRING,
    product_line STRING,
    quantity INT,
    unit_price DOUBLE,
    revenue DOUBLE
)
PARTITIONED BY (transaction_year INT, transaction_month INT)
STORED AS ORC
TBLPROPERTIES ('orc.compress'='SNAPPY');
```

## Dynamic partition configuration and insertion

```sql
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;

INSERT OVERWRITE TABLE retail_sales_orc
PARTITION (transaction_year, transaction_month)
SELECT
    transaction_id,
    transaction_date,
    region,
    product_category,
    product_line,
    quantity,
    unit_price,
    revenue,
    YEAR(CAST(transaction_date AS DATE)),
    MONTH(CAST(transaction_date AS DATE))
FROM retail_staging;
```

The date conversion assumes `transaction_date` can be cast to a Hive `DATE`. If the CSV uses another date format, parse it with the appropriate date function before deriving year and month.

## Bucketing example

A bucketed table can be created separately for a chosen analysis layout:

```sql
CREATE TABLE IF NOT EXISTS retail_sales_bucketed (
    transaction_id STRING,
    transaction_date STRING,
    region STRING,
    product_category STRING,
    product_line STRING,
    quantity INT,
    unit_price DOUBLE,
    revenue DOUBLE
)
CLUSTERED BY (product_category) INTO 8 BUCKETS
STORED AS ORC;
```

Populate it:

```sql
INSERT OVERWRITE TABLE retail_sales_bucketed
SELECT
    transaction_id,
    transaction_date,
    region,
    product_category,
    product_line,
    quantity,
    unit_price,
    revenue
FROM retail_staging;
```

> **Note:** Bucketing behavior depends on Hive version and table settings. Verify the bucket files and execution plan in your environment. The example uses 8 buckets; it is not a claim that 8 is optimal for every dataset.

## Complex data type example

Hive supports nested structures such as an array of item structures:

```sql
CREATE TABLE IF NOT EXISTS retail_order_items (
    order_id STRING,
    items ARRAY<STRUCT<
        item_id:INT,
        quantity:INT,
        price:DOUBLE
    >>
)
STORED AS ORC;
```

The input format and loading method must match the nested data representation.

## Example analytical queries

**1. Top product lines by revenue**

```sql
SELECT
    product_line,
    SUM(revenue) AS total_revenue
FROM retail_sales_orc
GROUP BY product_line
ORDER BY total_revenue DESC
LIMIT 10;
```

**2. Monthly revenue**

```sql
SELECT
    transaction_year,
    transaction_month,
    SUM(revenue) AS monthly_revenue
FROM retail_sales_orc
GROUP BY transaction_year, transaction_month
ORDER BY transaction_year, transaction_month;
```

**3. Regional revenue**

```sql
SELECT
    region,
    SUM(revenue) AS regional_revenue
FROM retail_sales_orc
GROUP BY region
ORDER BY regional_revenue DESC;
```

## BI connectivity

1. Start Hadoop and the Hive services required by your installation.
2. Start or confirm HiveServer2 is running.
3. Connect Beeline or a BI tool using the configured HiveServer2 host, port, authentication method, and JDBC driver.
4. Select the `retail_warehouse` database and query the warehouse table.

Example Beeline connection (replace host, port, and authentication options with your environment's settings):

```bash
beeline -u 'jdbc:hive2://<host>:<port>/retail_warehouse'
```

## Key points for viva

- **ORC:** Optimized Row Columnar file format designed for efficient Hive storage and queries.
- **Partitioning:** Organizes data into directory partitions, here by year and month.
- **Bucketing:** Divides table data into a fixed number of files based on a hash of the bucket column.
- **Dynamic partitioning:** Hive derives partition values during insertion.
- **Complex types:** Hive supports structures such as arrays and structs.
- **HiveServer2/JDBC:** Provides a connection interface for SQL clients and BI tools.

---

## Overall Execution Checklist

- [ ] Confirm Hadoop and HDFS are running.
- [ ] Create the required HDFS input directories.
- [ ] Upload the sample/input files to HDFS.
- [ ] Run Program 1 in Hive and verify the salary filter.
- [ ] Run Program 2 in Pig and inspect the filtered sales output.
- [ ] Adapt and test the clickstream parser, Java UDF, and bot filter before running Project 1.
- [ ] Create the retail staging and ORC tables, load data, and run the analytical queries.
- [ ] Verify all output directories and query results.

## Important Notes

1. Replace every `<your-username>` placeholder with your actual HDFS username.
2. Replace `/path/to/retail_sales.csv` with the real local CSV path.
3. These are learning/demo workflows. File paths, service commands, UDF registration, log parsing, date parsing, and Hive settings may need adjustment for your installed versions and actual datasets.
4. Do not describe the clickstream example as a completed terabyte-scale benchmark unless it has been tested at that scale.
5. Keep generated output folders separate from input folders so that rerunning a job does not accidentally read its own output.
