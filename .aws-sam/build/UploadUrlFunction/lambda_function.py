import boto3
import json
import os
import uuid
import logging
import re

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3 = boto3.client("s3")

BUCKET_NAME = os.environ["BUCKET_NAME"]
URL_EXPIRATION = 300


def lambda_handler(event, context):
    try:
        body = json.loads(event.get("body") or "{}")

        file_name = body.get("file_name")

        if not file_name:
            return response(400, {"error": "file_name is required"})

        # Accept only CSV files
        file_name = file_name.replace("\\", "/").split("/")[-1]

        if not file_name.lower().endswith(".csv"):
            return response(400, {"error": "Only CSV files are allowed"})

        # Remove unsafe characters from filename
        safe_name = re.sub(r"[^a-zA-Z0-9.-]", "", file_name)

        # Generate a unique S3 object key
        unique_id = str(uuid.uuid4())
        object_key = f"input/{unique_id}_{safe_name}"

        # Generate pre-signed URL
        upload_url = s3.generate_presigned_url(
            ClientMethod="put_object",
            Params={
                "Bucket": BUCKET_NAME,
                "Key": object_key
            },
            ExpiresIn=URL_EXPIRATION
        )

        logger.info("Generated upload URL for %s", object_key)

        return response(200, {
            "upload_url": upload_url,
            "bucket": BUCKET_NAME,
            "key": object_key,
            "expires_in": URL_EXPIRATION
        })

    except Exception:
        logger.exception("Failed to generate upload URL")
        return response(500, {"error": "Could not generate upload URL"})


def response(status_code, body):
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "application/json"
        },
        "body": json.dumps(body)
    }