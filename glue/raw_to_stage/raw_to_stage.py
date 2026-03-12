"""
AWS Glue Job #1 — Raw → Stage (SDLF Layer 0→1)
- Reads JSON from S3 Raw
- PII masking: SHA-256 hash on customer_id, vehicle_vin, policy_number
- Data quality checks (NOT NULL, valid values, range checks)
- MERGE INTO Iceberg tables on S3 Stage
- Partitioned by date/province/brand
"""

import sys
import hashlib
from datetime import datetime

from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# ──────────────────────────────────────────────
# Init
# ──────────────────────────────────────────────

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "S3_BUCKET_RAW",
    "S3_BUCKET_STAGE",
    "GLUE_DATABASE",
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

BUCKET_RAW = args["S3_BUCKET_RAW"]
BUCKET_STAGE = args["S3_BUCKET_STAGE"]
DATABASE = args["GLUE_DATABASE"]

# ──────────────────────────────────────────────
# UDF — SHA-256 hash for PII masking
# ──────────────────────────────────────────────

@F.udf(StringType())
def sha256_hash(value):
    if value is None:
        return None
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


# ──────────────────────────────────────────────
# Process Service Orders
# ──────────────────────────────────────────────

def process_service_orders():
    print("Processing Service Orders: Raw → Stage")

    # Read JSON from S3 Raw
    # - recursiveFileLookup for nested date partitions (yyyy/MM/dd/HH/)
    # - multiLine for array-formatted JSON files ([{...}, {...}])
    raw_path = f"s3://{BUCKET_RAW}/service_orders/"
    df = spark.read.option("multiLine", True).option("recursiveFileLookup", True).json(raw_path)

    if df.rdd.isEmpty():
        print("No new service orders to process")
        return

    record_count = df.count()
    print(f"Read {record_count} raw service orders")

    # ── Data quality checks ──
    # NOT NULL critical fields
    df_valid = df.filter(
        F.col("work_order_id").isNotNull()
        & F.col("created_at").isNotNull()
        & F.col("status").isNotNull()
        & F.col("service_centre_id").isNotNull()
        & F.col("glass_type").isNotNull()
    )

    rejected = record_count - df_valid.count()
    if rejected > 0:
        print(f"WARNING: {rejected} records rejected (NULL critical fields)")

    # Valid status values
    valid_statuses = ["SCHEDULED", "IN_PROGRESS", "COMPLETED", "CANCELLED", "ESCALATED"]
    df_valid = df_valid.filter(F.col("status").isin(valid_statuses))

    # Valid provinces
    valid_provinces = ["QC", "ON", "BC", "AB", "MB", "SK", "NS", "NB", "NL", "PE"]
    df_valid = df_valid.filter(F.col("province").isin(valid_provinces))

    # Amount range check ($50 - $5000)
    df_valid = df_valid.filter(
        (F.col("amount_charged_cad") >= 50)
        & (F.col("amount_charged_cad") <= 5000)
    )

    # Duration range check (20 - 300 min)
    df_valid = df_valid.filter(
        (F.col("job_duration_minutes") >= 20)
        & (F.col("job_duration_minutes") <= 300)
    )

    final_count = df_valid.count()
    print(f"After quality checks: {final_count} valid records ({record_count - final_count} filtered)")

    # ── PII masking ──
    df_masked = df_valid.withColumn(
        "customer_id", sha256_hash(F.col("customer_id"))
    ).withColumn(
        "vehicle_vin", sha256_hash(F.col("vehicle_vin"))
    )

    # ── Add processing metadata ──
    df_masked = df_masked.withColumn(
        "processed_at", F.current_timestamp()
    ).withColumn(
        "processing_date", F.to_date(F.col("created_at"))
    )

    # ── Sort by partition columns (required by Iceberg clustered writer) ──
    df_masked = df_masked.sortWithinPartitions(
        "processing_date", "province", "brand"
    )

    # ── Write to Iceberg ──
    table_name = f"glue_catalog.{DATABASE}.stage_service_orders"

    df_masked.writeTo(table_name).tableProperty(
        "format-version", "2"
    ).tableProperty(
        "write.distribution-mode", "hash"
    ).partitionedBy(
        F.col("processing_date"), F.col("province"), F.col("brand")
    ).createOrReplace()

    print(f"Wrote {final_count} service orders to {table_name}")


# ──────────────────────────────────────────────
# Process Insurance Claims
# ──────────────────────────────────────────────

def process_claims():
    print("Processing Insurance Claims: Raw → Stage")

    raw_path = f"s3://{BUCKET_RAW}/claims/"
    df = spark.read.option("multiLine", True).option("recursiveFileLookup", True).json(raw_path)

    if df.rdd.isEmpty():
        print("No new claims to process")
        return

    record_count = df.count()
    print(f"Read {record_count} raw claims")

    # ── Data quality checks ──
    df_valid = df.filter(
        F.col("claim_id").isNotNull()
        & F.col("work_order_id").isNotNull()
        & F.col("fnol_timestamp").isNotNull()
        & F.col("status").isNotNull()
        & F.col("insurer_code").isNotNull()
    )

    valid_claim_statuses = [
        "OPEN", "APPROVED", "COMPLETED",
        "INVOICE_SUBMITTED", "SETTLED", "REJECTED", "DISPUTED"
    ]
    df_valid = df_valid.filter(F.col("status").isin(valid_claim_statuses))

    # Amount consistency: approved <= claim
    df_valid = df_valid.filter(
        (F.col("approved_amount_cad").isNull())
        | (F.col("approved_amount_cad") <= F.col("claim_amount_cad"))
    )

    # SLA coherence: settlement >= approval
    df_valid = df_valid.filter(
        (F.col("days_to_settlement").isNull())
        | (F.col("days_to_settlement") >= F.col("days_to_approval"))
    )

    final_count = df_valid.count()
    print(f"After quality checks: {final_count} valid records")

    # ── PII masking ──
    df_masked = df_valid.withColumn(
        "customer_id", sha256_hash(F.col("customer_id"))
    ).withColumn(
        "policy_number", sha256_hash(F.col("policy_number"))
    )

    # ── Add processing metadata ──
    df_masked = df_masked.withColumn(
        "processed_at", F.current_timestamp()
    ).withColumn(
        "processing_date", F.to_date(F.col("fnol_timestamp"))
    )

    # ── Sort by partition columns (required by Iceberg clustered writer) ──
    df_masked = df_masked.sortWithinPartitions(
        "processing_date", "province", "insurer_code"
    )

    # ── Write to Iceberg ──
    table_name = f"glue_catalog.{DATABASE}.stage_claims"

    df_masked.writeTo(table_name).tableProperty(
        "format-version", "2"
    ).tableProperty(
        "write.distribution-mode", "hash"
    ).partitionedBy(
        F.col("processing_date"), F.col("province"), F.col("insurer_code")
    ).createOrReplace()

    print(f"Wrote {final_count} claims to {table_name}")


# ──────────────────────────────────────────────
# Run
# ──────────────────────────────────────────────

process_service_orders()
process_claims()

job.commit()
print("Glue Job #1 (Raw → Stage) completed successfully")
