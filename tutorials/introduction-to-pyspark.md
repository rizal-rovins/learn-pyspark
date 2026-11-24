**PySpark** is the Python API for Apache Spark. It lets you write ordinary Python code that Spark runs in parallel across many machines, so the same few lines work on a 10 MB file on your laptop and on terabytes of data in a cluster.

This tutorial explains what PySpark is, where to run it, and walks you through your first DataFrame, from creating it to filtering and grouping it. Every example comes with the exact output it produces.

---

### 1. What is PySpark?

[Apache Spark](https://spark.apache.org/) is an engine for processing large datasets. It splits the data into pieces called **partitions** and processes them at the same time on many CPU cores, or many machines.

PySpark is how you talk to Spark from Python:

- You write Python, using Spark's **DataFrame API** (tables with named columns, like a spreadsheet or a SQL table).
- Spark turns your code into an optimized plan and runs it on the cluster.
- You get the result back as a new DataFrame, a printed table, or files written to storage.

**When should you use PySpark instead of pandas?**

| | pandas | PySpark |
|---|---|---|
| Runs on | One machine | One machine or a whole cluster |
| Data size | Must fit in memory | Gigabytes to terabytes |
| Execution | Runs each line immediately | Builds a plan, runs it when you ask for a result |
| Best for | Small data, quick analysis | Large data, production data pipelines |

If your data fits comfortably in memory on one machine, pandas is simpler. When it does not, or when you build pipelines that will grow, PySpark is the standard tool in data engineering. It is what you write in Databricks, AWS EMR, Azure Synapse and Microsoft Fabric.

---

### 2. Where Can You Run PySpark?

| Where | What you need |
|---|---|
| **Our [PySpark Online Compiler](/pyspark-online-compiler)** | Nothing. Open it and start typing. |
| **Your own computer** | Python, Java 17, and `pip install pyspark` |
| **Databricks notebooks** | Nothing. A ready-made session called `spark` already exists. |

To install it locally, run:

```bash
pip install pyspark
```

PySpark needs Java to run, because Spark itself runs on the Java Virtual Machine. If you see an error about `JAVA_HOME` when you start PySpark, install Java 17 and try again.

---

### 3. The SparkSession: Your Entry Point

Every PySpark program starts with a **SparkSession**. It is the object you use to create DataFrames, read files and run SQL:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("PySpark Basics") \
    .getOrCreate()

print(type(spark).__name__)
```

```text
SparkSession
```

- `appName` gives your application a name, which shows up in the Spark UI.
- `getOrCreate()` returns the existing session if there is one, or creates a new one. That is why you can safely run this code more than once.

By convention, the session is always called `spark`. The next tutorial, [Setting Up Spark Session](/tutorials/pyspark/setting-up-spark-session), covers the configuration options in detail.

---

### 4. Your First DataFrame

A **DataFrame** is a table: rows of data organized into named columns. The quickest way to make one is from a Python list:

```python
data = [
    (1, "Asha",  "Engineering", 95000, "Bengaluru"),
    (2, "Ben",   "Engineering", 82000, "Pune"),
    (3, "Chen",  "Sales",       60000, "Mumbai"),
    (4, "Divya", "Sales",       65000, "Mumbai"),
    (5, "Elena", "Marketing",   58000, "Delhi"),
    (6, "Farid", "Engineering", 82000, "Bengaluru"),
]
columns = ["emp_id", "name", "dept", "salary", "city"]

df = spark.createDataFrame(data, columns)
df.show()
```

```text
+------+-----+-----------+------+---------+
|emp_id| name|       dept|salary|     city|
+------+-----+-----------+------+---------+
|     1| Asha|Engineering| 95000|Bengaluru|
|     2|  Ben|Engineering| 82000|     Pune|
|     3| Chen|      Sales| 60000|   Mumbai|
|     4|Divya|      Sales| 65000|   Mumbai|
|     5|Elena|  Marketing| 58000|    Delhi|
|     6|Farid|Engineering| 82000|Bengaluru|
+------+-----+-----------+------+---------+
```

Each tuple in `data` becomes a row, and `columns` names the columns. `show()` prints up to 20 rows.

> **Tip:** `show()` cuts off values longer than 20 characters. Use `show(truncate=False)` to see them in full.

---

### 5. Checking the Schema

Every DataFrame has a **schema**: the name and data type of each column. `printSchema()` displays it:

```python
df.printSchema()
```

```text
root
 |-- emp_id: long (nullable = true)
 |-- name: string (nullable = true)
 |-- dept: string (nullable = true)
 |-- salary: long (nullable = true)
 |-- city: string (nullable = true)
```

PySpark worked out the types from the Python values: whole numbers became `long` (a 64-bit integer) and text became `string`. `nullable = true` means a column is allowed to contain missing values (`null`).

Two more quick ways to inspect a DataFrame:

```python
print(df.columns)
print(df.count())
```

```text
['emp_id', 'name', 'dept', 'salary', 'city']
6
```

---

### 6. Reading Data from Files

In real work, data comes from files or tables rather than Python lists. `spark.read` loads them into a DataFrame. In the [online compiler](/pyspark-online-compiler), sample files are ready in the `/samples/` folder:

```python
customers = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/samples/customers.csv")

customers.show(5)
```

- `header` tells Spark that the first line holds column names.
- `inferSchema` asks Spark to detect number and date columns. Without it, every column is read as a string.
- The same pattern works for other formats: `spark.read.json(...)`, `spark.read.parquet(...)`.

The [Reading & Writing Files](/tutorials/pyspark/reading-writing-files) tutorial covers this in depth.

---

### 7. Transforming Data

You change a DataFrame by calling methods on it. Each method returns a **new** DataFrame; the original is never modified.

**Select columns** with `select()`:

```python
df.select("name", "salary").show()
```

```text
+-----+------+
| name|salary|
+-----+------+
| Asha| 95000|
|  Ben| 82000|
| Chen| 60000|
|Divya| 65000|
|Elena| 58000|
|Farid| 82000|
+-----+------+
```

**Keep only some rows** with `filter()`:

```python
from pyspark.sql import functions as F

df.filter(F.col("salary") > 80000).show()
```

```text
+------+-----+-----------+------+---------+
|emp_id| name|       dept|salary|     city|
+------+-----+-----------+------+---------+
|     1| Asha|Engineering| 95000|Bengaluru|
|     2|  Ben|Engineering| 82000|     Pune|
|     6|Farid|Engineering| 82000|Bengaluru|
+------+-----+-----------+------+---------+
```

`F.col("salary")` refers to a column. Importing the functions module as `F` is the common convention, and you will see it throughout these tutorials.

**Add a column** with `withColumn()`:

```python
df.withColumn("bonus", F.col("salary") * 0.10) \
  .select("name", "salary", "bonus") \
  .show()
```

```text
+-----+------+------+
| name|salary| bonus|
+-----+------+------+
| Asha| 95000|9500.0|
|  Ben| 82000|8200.0|
| Chen| 60000|6000.0|
|Divya| 65000|6500.0|
|Elena| 58000|5800.0|
|Farid| 82000|8200.0|
+-----+------+------+
```

Notice how the methods are chained: each one works on the result of the previous one. Reading top to bottom tells you exactly what happens to the data.

**Group and summarize** with `groupBy()` and `agg()`:

```python
df.groupBy("dept") \
  .agg(
      F.count("*").alias("headcount"),
      F.avg("salary").alias("avg_salary"),
  ) \
  .orderBy("dept") \
  .show()
```

```text
+-----------+---------+-----------------+
|       dept|headcount|       avg_salary|
+-----------+---------+-----------------+
|Engineering|        3|86333.33333333333|
|  Marketing|        1|          58000.0|
|      Sales|        2|          62500.0|
+-----------+---------+-----------------+
```

Each of these operations has its own tutorial later in the series, starting with [Selecting Columns](/tutorials/pyspark/selecting-columns).

---

### 8. Transformations and Actions: Spark Is Lazy

PySpark methods come in two kinds:

| Kind | What it does | Examples |
|---|---|---|
| **Transformation** | Describes a new DataFrame. Nothing runs yet. | `select()`, `filter()`, `withColumn()`, `groupBy()`, `orderBy()` |
| **Action** | Asks for a result, so Spark runs the work. | `show()`, `count()`, `collect()`, writing to a file |

This is called **lazy evaluation**. When you call a transformation, Spark only records the step in a plan:

```python
high_earners = df.filter(F.col("salary") > 80000).select("name", "dept")
print(type(high_earners).__name__)
```

```text
DataFrame
```

No data was filtered yet; `high_earners` is just a plan. The work happens when you call an action:

```python
print(high_earners.count())
```

```text
3
```

Why wait? Because when Spark sees the whole plan before running it, it can optimize it. For example, it can read only the columns you need, and apply filters as early as possible so less data moves around. The theory article on [lazy evaluation](/tutorials/spark-theory/lazy-evaluation-dag) explains what happens behind the scenes.

> **Common mistake:** Calling an action such as `count()` or `show()` after every step "to check". Each action runs the plan again from the start, which on large data can mean reading the source files again. Use actions when you need a result, not after every line.

---

### 9. PySpark and SQL Work Together

If you know SQL, you can use it directly on a DataFrame. Register the DataFrame as a temporary view, then query it with `spark.sql()`:

```python
df.createOrReplaceTempView("employees")

spark.sql("""
    SELECT dept, MAX(salary) AS top_salary
    FROM employees
    GROUP BY dept
    ORDER BY dept
""").show()
```

```text
+-----------+----------+
|       dept|top_salary|
+-----------+----------+
|Engineering|     95000|
|  Marketing|     58000|
|      Sales|     65000|
+-----------+----------+
```

`spark.sql()` returns a regular DataFrame, so you can mix SQL and Python methods freely. Both go through the same optimizer, so neither is faster. The [Spark SQL tutorials](/tutorials/spark-sql/introduction-to-spark-sql) cover the SQL side step by step.

---

### 10. A Note on RDDs

You may see **RDDs** (Resilient Distributed Datasets) in older code and articles. They are Spark's original, lower-level API: collections of Python objects with no column names and no optimizer.

For new code, use DataFrames. They are easier to read, and Spark can optimize them far better. You rarely need RDDs in day-to-day data engineering. If you are curious how they work, see [RDDs in Spark](/tutorials/spark-theory/rdds-in-spark).

---

### 11. Try It in the Online Compiler

Copy this into the [PySpark Online Compiler](/pyspark-online-compiler) and run it:

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("PySpark Basics").getOrCreate()

data = [
    (1, "Asha",  "Engineering", 95000, "Bengaluru"),
    (2, "Ben",   "Engineering", 82000, "Pune"),
    (3, "Chen",  "Sales",       60000, "Mumbai"),
    (4, "Divya", "Sales",       65000, "Mumbai"),
    (5, "Elena", "Marketing",   58000, "Delhi"),
    (6, "Farid", "Engineering", 82000, "Bengaluru"),
]
columns = ["emp_id", "name", "dept", "salary", "city"]

df = spark.createDataFrame(data, columns)

# Look at the data and its schema
df.show()
df.printSchema()

# Employees earning more than 80,000
df.filter(F.col("salary") > 80000).select("name", "dept", "salary").show()

# Headcount and average salary per department
df.groupBy("dept") \
  .agg(F.count("*").alias("headcount"), F.avg("salary").alias("avg_salary")) \
  .orderBy("dept") \
  .show()
```

Then try changing it: filter on a different city, or add a column with `withColumn()`.

---

### Summary

- PySpark is the Python API for Apache Spark. It runs your code in parallel, on one machine or a whole cluster.
- Use it when data is too big for pandas, or for production data pipelines.
- Every program starts with a `SparkSession`, named `spark` by convention.
- A DataFrame is a table with named, typed columns. Create one with `spark.createDataFrame()` or load one with `spark.read`.
- `select()`, `filter()`, `withColumn()` and `groupBy()` are transformations: they return a new DataFrame and run nothing yet.
- `show()`, `count()` and `collect()` are actions: they make Spark run the plan.
- You can mix PySpark and SQL freely with `createOrReplaceTempView()` and `spark.sql()`.

Next, you will learn how to create and configure a SparkSession.
