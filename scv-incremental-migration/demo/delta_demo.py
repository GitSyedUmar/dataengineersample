"""
Demo: daily snapshot delta (insert / update / delete) with PySpark.
Uses synthetic data only. Mirrors the core logic of the SCV incremental load.

Run:  pip install pyspark
      cd demo && python delta_demo.py
"""
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
         .appName("scv-delta-demo")
         .master("local[*]")
         .getOrCreate())

KEY = "policy_id"
BUSINESS_COLS = ["customer_name", "city", "coverage_amount", "status"]

prev = spark.read.option("header", True).csv("sample_data/policy_day1.csv")
curr = spark.read.option("header", True).csv("sample_data/policy_day2.csv")


def with_hash(df):
    """One hash over all business columns, so changes can be detected cheaply."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in BUSINESS_COLS]
    return df.withColumn("row_hash", F.sha2(F.concat_ws("||", *parts), 256))


prev_h = with_hash(prev).select(KEY, F.col("row_hash").alias("prev_hash"))
curr_h = with_hash(curr)

joined = curr_h.join(prev_h, on=KEY, how="full_outer")

delta = (joined
         .withColumn(
             "change_type",
             F.when(F.col("prev_hash").isNull(), "I")                      # new today
              .when(F.col("row_hash").isNull(), "D")                       # gone today
              .when(F.col("row_hash") != F.col("prev_hash"), "U")          # changed
              .otherwise("N"))                                             # unchanged
         .filter(F.col("change_type") != "N")
         .withColumn("load_date", F.current_date()))

delta.select(KEY, *BUSINESS_COLS, "change_type", "load_date").show(truncate=False)

# Output 1: partitioned Parquet (queryable via Athena when on S3 + Glue Catalog)
delta.write.mode("overwrite").partitionBy("load_date").parquet("output/delta_parquet")

# Output 2: pipe-delimited file for a downstream consumer
(delta.select(KEY, *BUSINESS_COLS, "change_type")
      .coalesce(1)
      .write.mode("overwrite")
      .option("header", True).option("sep", "|")
      .csv("output/delta_pipe"))

spark.stop()
