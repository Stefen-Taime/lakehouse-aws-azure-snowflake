"""
Azure Function — Blob to S3 Transfer (v2 programming model)
Called by ADF Azure Function Activity to copy staged data from Azure Blob to AWS S3 Raw.
"""

import json
import logging
import os

import azure.functions as func
import boto3
from azure.storage.blob import BlobServiceClient

app = func.FunctionApp(http_auth_level=func.AuthLevel.FUNCTION)


@app.route(route="blob_to_s3", methods=["POST"])
def blob_to_s3(req: func.HttpRequest) -> func.HttpResponse:
    logging.info("Blob-to-S3 transfer function triggered by ADF.")

    try:
        req_body = req.get_json()
        container_name = req_body.get("container")
        blob_prefix = req_body.get("prefix", "")
        s3_bucket = req_body.get("s3_bucket")
        s3_prefix = req_body.get("s3_prefix", "")
    except (ValueError, AttributeError):
        return func.HttpResponse(
            json.dumps({"error": "Invalid JSON body. Required: container, s3_bucket"}),
            status_code=400,
            mimetype="application/json",
        )

    if not container_name or not s3_bucket:
        return func.HttpResponse(
            json.dumps({"error": "container and s3_bucket are required"}),
            status_code=400,
            mimetype="application/json",
        )

    # Azure Blob client
    blob_conn_str = os.environ["AZURE_STORAGE_CONNECTION_STRING"]
    blob_service = BlobServiceClient.from_connection_string(blob_conn_str)
    container_client = blob_service.get_container_client(container_name)

    # AWS S3 client
    s3_client = boto3.client(
        "s3",
        region_name=os.environ.get("AWS_REGION", "ca-central-1"),
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    )

    transferred = 0
    errors = []

    # List and transfer blobs (skip deploy artifacts)
    blobs = container_client.list_blobs(name_starts_with=blob_prefix)
    for blob in blobs:
        if blob.name.startswith("_deploy/"):
            continue

        try:
            blob_client = container_client.get_blob_client(blob.name)
            blob_data = blob_client.download_blob().readall()

            s3_key = f"{s3_prefix}/{blob.name}" if s3_prefix else blob.name
            s3_client.put_object(
                Bucket=s3_bucket,
                Key=s3_key,
                Body=blob_data,
                ContentType="application/json",
            )

            logging.info(f"Transferred: {blob.name} -> s3://{s3_bucket}/{s3_key}")
            transferred += 1

        except Exception as e:
            error_msg = f"Failed to transfer {blob.name}: {str(e)}"
            logging.error(error_msg)
            errors.append(error_msg)

    result = {
        "status": "completed",
        "transferred": transferred,
        "errors": errors,
    }

    status_code = 200 if not errors else 207
    return func.HttpResponse(
        json.dumps(result),
        status_code=status_code,
        mimetype="application/json",
    )
