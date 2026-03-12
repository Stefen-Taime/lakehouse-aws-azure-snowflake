"""
AWS Glue Job #2 — Stage → Analytics (SDLF Layer 1→2)
- Reads Iceberg tables from S3 Stage
- Denormalization for analytics consumption
- MERGE INTO Iceberg tables on S3 Analytics
- These tables are consumed by Snowpipe → Snowflake → dbt
"""

import sys
from datetime import datetime

from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

# ──────────────────────────────────────────────
# Init
# ──────────────────────────────────────────────

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "S3_BUCKET_STAGE",
    "S3_BUCKET_ANALYTICS",
    "GLUE_DATABASE",
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

BUCKET_STAGE = args["S3_BUCKET_STAGE"]
BUCKET_ANALYTICS = args["S3_BUCKET_ANALYTICS"]
DATABASE = args["GLUE_DATABASE"]

# ──────────────────────────────────────────────
# Process Service Orders — Analytics layer
# ──────────────────────────────────────────────

def process_service_orders_analytics():
    print("Processing Service Orders: Stage → Analytics")

    table_name = f"glue_catalog.{DATABASE}.stage_service_orders"
    df = spark.table(table_name)

    if df.rdd.isEmpty():
        print("No service orders in stage")
        return

    record_count = df.count()
    print(f"Read {record_count} staged service orders")

    # ── Enrichment ──
    # Add derived columns for analytics
    df_enriched = df.withColumn(
        "is_adas_job", F.when(F.col("adas_required") == True, 1).otherwise(0)
    ).withColumn(
        "is_repair", F.when(F.col("service_type") == "REPAIR", 1).otherwise(0)
    ).withColumn(
        "is_replace", F.when(F.col("service_type") == "REPLACE", 1).otherwise(0)
    ).withColumn(
        "is_insurance_paid", F.when(F.col("payment_type") == "INSURANCE", 1).otherwise(0)
    ).withColumn(
        "is_completed", F.when(F.col("status") == "COMPLETED", 1).otherwise(0)
    ).withColumn(
        "is_cancelled", F.when(F.col("status") == "CANCELLED", 1).otherwise(0)
    ).withColumn(
        "is_escalated", F.when(F.col("status") == "ESCALATED", 1).otherwise(0)
    ).withColumn(
        "revenue_bucket",
        F.when(F.col("amount_charged_cad") < 150, "LOW")
         .when(F.col("amount_charged_cad") < 600, "MEDIUM")
         .when(F.col("amount_charged_cad") < 1000, "HIGH")
         .otherwise("PREMIUM")
    ).withColumn(
        "duration_bucket",
        F.when(F.col("job_duration_minutes") < 60, "QUICK")
         .when(F.col("job_duration_minutes") < 120, "STANDARD")
         .when(F.col("job_duration_minutes") < 180, "LONG")
         .otherwise("EXTENDED")
    ).withColumn(
        "analytics_timestamp", F.current_timestamp()
    )

    # ── Sort by partition columns (required by Iceberg clustered writer) ──
    df_enriched = df_enriched.sortWithinPartitions("processing_date", "province")

    # ── Write to Analytics Iceberg table ──
    analytics_table = f"glue_catalog.{DATABASE}.analytics_service_orders"

    df_enriched.writeTo(analytics_table).tableProperty(
        "format-version", "2"
    ).tableProperty(
        "write.distribution-mode", "hash"
    ).partitionedBy(
        F.col("processing_date"), F.col("province")
    ).createOrReplace()

    print(f"Wrote {record_count} service orders to analytics layer")


# ──────────────────────────────────────────────
# Process Claims — Analytics layer
# ──────────────────────────────────────────────

def process_claims_analytics():
    print("Processing Insurance Claims: Stage → Analytics")

    table_name = f"glue_catalog.{DATABASE}.stage_claims"
    df = spark.table(table_name)

    if df.rdd.isEmpty():
        print("No claims in stage")
        return

    record_count = df.count()
    print(f"Read {record_count} staged claims")

    # ── Enrichment ──
    df_enriched = df.withColumn(
        "delta_amount_cad",
        F.round(F.col("claim_amount_cad") - F.col("approved_amount_cad"), 2)
    ).withColumn(
        "is_settled", F.when(F.col("status") == "SETTLED", 1).otherwise(0)
    ).withColumn(
        "is_rejected", F.when(F.col("status") == "REJECTED", 1).otherwise(0)
    ).withColumn(
        "is_disputed", F.when(F.col("status") == "DISPUTED", 1).otherwise(0)
    ).withColumn(
        "is_fraud", F.when(F.col("fraud_flag") == True, 1).otherwise(0)
    ).withColumn(
        "is_adas_claim", F.when(F.col("adas_recalibration") == True, 1).otherwise(0)
    ).withColumn(
        "is_zero_deductible", F.when(F.col("deductible_cad") == 0, 1).otherwise(0)
    ).withColumn(
        "claim_amount_bucket",
        F.when(F.col("claim_amount_cad") < 200, "LOW")
         .when(F.col("claim_amount_cad") < 600, "MEDIUM")
         .when(F.col("claim_amount_cad") < 1000, "HIGH")
         .otherwise("PREMIUM")
    ).withColumn(
        "approval_speed",
        F.when(F.col("days_to_approval") == 0, "INSTANT")
         .when(F.col("days_to_approval") <= 1, "FAST")
         .when(F.col("days_to_approval") <= 3, "NORMAL")
         .otherwise("SLOW")
    ).withColumn(
        "settlement_speed",
        F.when(F.col("days_to_settlement") <= 15, "FAST")
         .when(F.col("days_to_settlement") <= 30, "NORMAL")
         .otherwise("SLOW")
    ).withColumn(
        "insurer_tier",
        F.when(F.col("insurer_code").isin("INTACT", "TD_INSURANCE", "DESJARDINS"), "PREFERRED")
         .when(F.col("insurer_code").isin("BELAIRDIRECT", "COOPERATORS", "AVIVA"), "STANDARD")
         .otherwise("OCCASIONAL")
    ).withColumn(
        "analytics_timestamp", F.current_timestamp()
    )

    # ── Sort by partition columns (required by Iceberg clustered writer) ──
    df_enriched = df_enriched.sortWithinPartitions("processing_date", "province")

    # ── Write to Analytics Iceberg table ──
    analytics_table = f"glue_catalog.{DATABASE}.analytics_claims"

    df_enriched.writeTo(analytics_table).tableProperty(
        "format-version", "2"
    ).tableProperty(
        "write.distribution-mode", "hash"
    ).partitionedBy(
        F.col("processing_date"), F.col("province")
    ).createOrReplace()

    print(f"Wrote {record_count} claims to analytics layer")


# ──────────────────────────────────────────────
# Run
# ──────────────────────────────────────────────

process_service_orders_analytics()
process_claims_analytics()

job.commit()
print("Glue Job #2 (Stage → Analytics) completed successfully")
