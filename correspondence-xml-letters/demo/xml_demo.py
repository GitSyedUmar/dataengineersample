"""
AWS Glue (PySpark) job: fixed-width flat file -> DataFrame (using a layout file)
-> transformation SQL stored in DynamoDB -> nested XML letters written to S3.

Synthetic-data demo of the Correspondence XML pipeline. Runs inside a Glue Spark job.

Glue job parameters (Job details > Job parameters):
    --INPUT_PATH      s3://<bucket>/input/policy_events.fixed.txt
    --LAYOUT_PATH     s3://<bucket>/config/layout.csv
    --CONFIG_TABLE    letter_config            (DynamoDB table, partition key: letter_type)
    --OUTPUT_BUCKET   <bucket>
    --OUTPUT_PREFIX   curated/xml

IAM role needs: s3:GetObject / s3:PutObject on the bucket, dynamodb:Scan on the table.
"""
import sys
import boto3
import xml.etree.ElementTree as ET

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Glue boilerplate
# ---------------------------------------------------------------------------
args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "INPUT_PATH", "LAYOUT_PATH", "CONFIG_TABLE", "OUTPUT_BUCKET", "OUTPUT_PREFIX"],
)
sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)


# ---------------------------------------------------------------------------
# 1. Layout file (colname, start, length, datatype) from S3. start is 1-based.
# ---------------------------------------------------------------------------
layout = (spark.read.option("header", True)
          .csv(args["LAYOUT_PATH"])
          .collect())                      # tiny file, safe to collect

# ---------------------------------------------------------------------------
# 2. Fixed-width file from S3 as plain text (single column "value"),
#    sliced with substring(start, length), trimmed and cast to its datatype
# ---------------------------------------------------------------------------
raw = spark.read.text(args["INPUT_PATH"])

columns = [
    F.trim(F.substring("value", int(r.start), int(r.length)))
     .cast(r.datatype)
     .alias(r.colname)
    for r in layout
]
policy_events = raw.select(*columns)
policy_events.createOrReplaceTempView("policy_events")


# ---------------------------------------------------------------------------
# 3. Transformation queries from DynamoDB (one item per letter type):
#    {"letter_type": "LAPSE", "transformation_query": "SELECT policy_id, ... FROM policy_events ..."}
# ---------------------------------------------------------------------------
def get_transformation_items(table_name):
    table = boto3.resource("dynamodb").Table(table_name)
    response = table.scan()
    items = response["Items"]
    while "LastEvaluatedKey" in response:                      # handle pagination
        response = table.scan(ExclusiveStartKey=response["LastEvaluatedKey"])
        items.extend(response["Items"])
    return items


# ---------------------------------------------------------------------------
# 4. Nested row -> XML string (runs on the executors)
# ---------------------------------------------------------------------------
def _build(parent, key, value):
    node = ET.SubElement(parent, key)
    if isinstance(value, dict):
        for k, v in value.items():
            _build(node, k, v)
    else:
        node.text = "" if value is None else str(value)


def dict_to_xml(root_name, data):
    root = ET.Element(root_name)
    for k, v in data.items():
        _build(root, k, v)
    return ET.tostring(root, encoding="unicode")


def make_partition_writer(bucket, prefix):
    """Returns a function that writes one XML object per row to S3."""
    def write_partition(rows):
        s3 = boto3.client("s3")                               # one client per partition
        for row in rows:
            data = row.asDict(recursive=True)                 # nested structs -> nested dicts
            policy_id = data.pop("policy_id")
            letter_type = data.pop("event_type")
            s3.put_object(
                Bucket=bucket,
                Key=f"{prefix}/{letter_type.lower()}/{policy_id}.xml",
                Body=dict_to_xml("letter", data).encode("utf-8"),
                ContentType="application/xml",
            )
    return write_partition


# ---------------------------------------------------------------------------
# 5. Run each stored query with spark.sql and write the XML letters to S3
#    The S3 object-created events then trigger EventBridge -> Lambda consolidation.
# ---------------------------------------------------------------------------
writer = make_partition_writer(args["OUTPUT_BUCKET"], args["OUTPUT_PREFIX"])

for item in get_transformation_items(args["CONFIG_TABLE"]):
    xml_df = spark.sql(item["transformation_query"])          # xml_df = spark.sql(query)
    xml_df.foreachPartition(writer)

job.commit()
