"""
Demo: mask sensitive fields, build nested structs, write one XML per letter.
Synthetic data only. Mirrors the core logic of the Correspondence XML pipeline.

Run:  pip install pyspark
      cd demo && python xml_demo.py
"""
import os
from pyspark.sql import SparkSession, functions as F
from xml_utils import dict_to_xml

spark = (SparkSession.builder
         .appName("xml-letters-demo")
         .master("local[*]")
         .getOrCreate())

df = spark.read.option("header", True).csv("sample_data/policy_events.csv")

# 1. Data masking (keep last 4 of policy number; hide most of email and name)
masked = (df
    .withColumn("policy_number", F.concat(F.lit("*******"), F.substring("policy_number", -4, 4)))
    .withColumn("email", F.regexp_replace("email", r"(^.).*(@.*$)", r"$1***$2"))
    .withColumn("customer_name", F.regexp_replace("customer_name", r"(\b\w)\w*", r"$1***")))

# 2. Nested structs: header / policyholder (with address) / policy
nested = masked.select(
    "event_type",
    F.struct(
        F.col("event_type").alias("letter_type"),
        F.current_date().cast("string").alias("generated_date"),
    ).alias("header"),
    F.struct(
        F.col("customer_name").alias("name"),
        F.col("email").alias("email"),
        F.struct(
            F.col("address_line").alias("line"),
            F.col("city").alias("city"),
        ).alias("address"),
    ).alias("policyholder"),
    F.struct(
        F.col("policy_number").alias("number"),
        F.col("amount_due").alias("amount_due"),
        F.col("due_date").alias("due_date"),
    ).alias("policy"),
)

# 3. Convert each row to XML and write one file per letter
os.makedirs("output/xml", exist_ok=True)
for i, row in enumerate(nested.collect(), start=1):
    data = row.asDict(recursive=True)
    letter_type = data.pop("event_type")
    xml = dict_to_xml("letter", data)
    with open(f"output/xml/{letter_type.lower()}_{i:04d}.xml", "w") as f:
        f.write(xml)

print("Wrote", len(os.listdir("output/xml")), "XML files to output/xml")
spark.stop()
