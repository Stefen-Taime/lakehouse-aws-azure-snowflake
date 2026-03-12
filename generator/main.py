"""
Insurance Claims Generator — Vitrex Canada POC
Generates daily batch of insurance claims.

Flow:
  1. Write to Azure Blob Storage (staging — simulates on-prem/Azure source)
  2. Copy from Blob to S3 Raw (simulates ADF Copy Activity Azure → AWS)

In production, ADF orchestrates this via scheduled triggers.
ADF S3 connector is source-only, so the Blob→S3 transfer is done here.
"""

import json
import os
import random
from datetime import datetime, timedelta, timezone
from typing import Any

import boto3
from azure.storage.blob import BlobServiceClient
import yaml


# ──────────────────────────────────────────────
# Load config
# ──────────────────────────────────────────────

def load_config() -> dict:
    config_path = os.path.join(
        os.path.dirname(__file__), "..", "simulator", "scenarios.yaml"
    )
    with open(config_path) as f:
        return yaml.safe_load(f)


# ──────────────────────────────────────────────
# Distributions
# ──────────────────────────────────────────────

CLAIM_STATUS_WEIGHTS = {
    "SETTLED": 0.75,
    "REJECTED": 0.08,
    "DISPUTED": 0.05,
    "OPEN": 0.05,
    "APPROVED": 0.04,
    "INVOICE_SUBMITTED": 0.03,
}

INSURER_TIERS = {
    "INTACT": "PREFERRED",
    "TD_INSURANCE": "PREFERRED",
    "DESJARDINS": "PREFERRED",
    "BELAIRDIRECT": "STANDARD",
    "COOPERATORS": "STANDARD",
    "AVIVA": "STANDARD",
    "RSA": "OCCASIONAL",
    "AUTRES": "OCCASIONAL",
}

OEM_OEQ_WEIGHTS = {"OEM": 0.35, "OEQ": 0.65}


def weighted_choice(dist: dict[str, float]) -> str:
    keys = list(dist.keys())
    weights = list(dist.values())
    return random.choices(keys, weights=weights, k=1)[0]


# ──────────────────────────────────────────────
# Claim generation
# ──────────────────────────────────────────────

def generate_claim(
    cfg: dict, claim_date: datetime, claim_index: int
) -> dict[str, Any]:
    distributions = cfg["distributions"]

    insurer_code = weighted_choice(distributions["insurers"])
    province = weighted_choice(distributions["provinces"])
    glass_type = weighted_choice(distributions["glass_type"])
    service_type = weighted_choice(distributions["service_type"])
    status = weighted_choice(CLAIM_STATUS_WEIGHTS)
    oem_oeq = weighted_choice(OEM_OEQ_WEIGHTS)

    # ADAS recalibration
    adas = False
    if service_type == "REPLACE" and glass_type == "WINDSHIELD":
        adas = random.random() < 0.45

    # Amounts calibrated from PRD
    if service_type == "REPAIR":
        claim_amount = round(random.uniform(80, 150), 2)
        deductible = round(random.uniform(0, 200), 2)
    elif adas:
        claim_amount = round(random.uniform(900, 1500), 2)
        deductible = round(random.uniform(250, 500), 2)
    elif glass_type == "WINDSHIELD":
        claim_amount = round(random.uniform(300, 600), 2)
        deductible = round(random.uniform(200, 500), 2)
    else:
        claim_amount = round(random.uniform(200, 500), 2)
        deductible = round(random.uniform(200, 300), 2)

    # Zero-deductible endorsement (~30%, popular in AB/SK)
    if province in ("AB", "SK") and random.random() < 0.30:
        deductible = 0.0
    elif random.random() < 0.15:
        deductible = 0.0

    # Approved amount: ~92% of claim (8% delta from PRD)
    if status == "REJECTED":
        approved_amount = 0.0
    else:
        adjustment = random.uniform(0.88, 0.96)
        approved_amount = round(claim_amount * adjustment, 2)

    # SLA delays
    tier = INSURER_TIERS.get(insurer_code, "STANDARD")
    if service_type == "REPAIR":
        days_to_approval = 0
    else:
        days_to_approval = random.randint(0, 3)

    if tier == "PREFERRED":
        days_to_settlement = random.randint(10, 20)
    elif tier == "STANDARD":
        days_to_settlement = random.randint(15, 30)
    else:
        days_to_settlement = random.randint(20, 45)

    if status == "REJECTED":
        days_to_settlement = 0

    # Fraud detection
    fraud_flag = False
    customer_id = f"CUST-{random.randint(1, 50000):06d}"

    # 3% base fraud rate
    if random.random() < 0.03:
        fraud_flag = True

    # FNOL timestamp
    fnol_offset_hours = random.randint(1, 72)
    fnol_timestamp = claim_date - timedelta(hours=fnol_offset_hours)

    # Suspect: very short FNOL + high amount
    if fnol_offset_hours < 1 and claim_amount > 1000:
        fraud_flag = True

    claim_id = f"CLM-{claim_date.strftime('%Y%m%d')}-{claim_index:05d}"
    work_order_id = f"WO-{random.randint(1, 999999):06d}"

    # Hash PII fields (policy_number generated then hashed for Stage)
    policy_raw = f"POL-{random.randint(100000, 999999)}"

    return {
        "claim_id": claim_id,
        "work_order_id": work_order_id,
        "fnol_timestamp": fnol_timestamp.isoformat(),
        "status": status,
        "insurer_code": insurer_code,
        "policy_number": policy_raw,
        "customer_id": customer_id,
        "deductible_cad": deductible,
        "claim_amount_cad": claim_amount,
        "approved_amount_cad": approved_amount,
        "glass_type": glass_type,
        "service_type": service_type,
        "glass_oem_or_oeq": oem_oeq,
        "adas_recalibration": adas,
        "province": province,
        "fraud_flag": fraud_flag,
        "days_to_approval": days_to_approval,
        "days_to_settlement": days_to_settlement,
    }


# ──────────────────────────────────────────────
# Season multiplier
# ──────────────────────────────────────────────

def get_season_multiplier(cfg: dict, now: datetime) -> float:
    month = now.month
    for season in cfg.get("seasons", {}).values():
        if month in season.get("months", []):
            return season["multiplier"]
    return 1.0


# ──────────────────────────────────────────────
# Step 1: Upload to Azure Blob (staging)
# ──────────────────────────────────────────────

def upload_to_blob(
    blob_service_client: BlobServiceClient,
    container_name: str,
    claims_json: str,
    blob_path: str,
) -> None:
    blob_client = blob_service_client.get_blob_client(
        container=container_name,
        blob=blob_path,
    )
    blob_client.upload_blob(claims_json, overwrite=True)
    print(f"  [Azure Blob] Staged to azure://{container_name}/{blob_path}")


# ──────────────────────────────────────────────
# Step 2: Copy from Blob to S3 (ADF simulated)
# In production, ADF Azure Function Activity does this.
# ──────────────────────────────────────────────

def copy_blob_to_s3(
    blob_service_client: BlobServiceClient,
    container_name: str,
    blob_path: str,
    s3_client,
    s3_bucket: str,
    s3_key: str,
) -> None:
    # Read from Blob
    blob_client = blob_service_client.get_blob_client(
        container=container_name,
        blob=blob_path,
    )
    blob_data = blob_client.download_blob().readall()

    # Write to S3
    s3_client.put_object(
        Bucket=s3_bucket,
        Key=s3_key,
        Body=blob_data,
        ContentType="application/json",
    )
    print(f"  [ADF Copy]   Transferred to s3://{s3_bucket}/{s3_key}")


# ──────────────────────────────────────────────
# Main
# ──────────────────────────────────────────────

def main():
    cfg = load_config()
    now = datetime.now(timezone.utc)

    # Azure Blob Storage connection
    connection_string = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
    if not connection_string:
        raise RuntimeError(
            "AZURE_STORAGE_CONNECTION_STRING env var is required. "
            "Get it from: terraform output -raw azure_storage_connection_string"
        )

    container_name = os.getenv("AZURE_CLAIMS_CONTAINER", "claims-staging")
    s3_bucket = os.getenv("S3_BUCKET_RAW", "vitrex-poc-dev-raw")
    aws_region = os.getenv("AWS_REGION", "ca-central-1")

    blob_service_client = BlobServiceClient.from_connection_string(connection_string)
    s3_client = boto3.client("s3", region_name=aws_region)

    multiplier = get_season_multiplier(cfg, now)
    defaults = cfg["defaults"]

    # Daily claims volume: ~65% of service orders are insurance-paid
    base_daily = (
        defaults["active_centres"]
        * defaults["base_jobs_per_centre_per_day"]
        * 0.65
    )
    daily_claims = int(base_daily * multiplier)

    # Add variance +/- 15%
    variance = int(daily_claims * 0.15)
    daily_claims += random.randint(-variance, variance)
    daily_claims = max(daily_claims, 10)

    batch_ts = int(now.timestamp() * 1000)
    blob_path = f"{now.strftime('%Y/%m/%d')}/batch_{batch_ts}.json"
    s3_key = f"claims/{blob_path}"

    print(f"Insurance Claims Generator (ADF dual-cloud flow)")
    print(f"  Date: {now.strftime('%Y-%m-%d %H:%M UTC')}")
    print(f"  Season multiplier: {multiplier}")
    print(f"  Generating {daily_claims} claims...")

    claims = [generate_claim(cfg, now, i) for i in range(daily_claims)]
    claims_json = json.dumps(claims, indent=2, default=str)

    # Step 1: Stage on Azure Blob (simulates source system writing to Azure)
    print(f"\nStep 1 — Stage to Azure Blob Storage:")
    upload_to_blob(blob_service_client, container_name, claims_json, blob_path)

    # Step 2: ADF Copy — Blob → S3 Raw (simulates ADF pipeline execution)
    print(f"\nStep 2 — ADF Copy Activity (Blob → S3 Raw):")
    copy_blob_to_s3(
        blob_service_client, container_name, blob_path,
        s3_client, s3_bucket, s3_key,
    )

    print(f"\nDone. {daily_claims} claims staged on Azure Blob and copied to S3 Raw.")
    print(f"  Azure Blob: azure://{container_name}/{blob_path}")
    print(f"  S3 Raw:     s3://{s3_bucket}/{s3_key}")


if __name__ == "__main__":
    main()
