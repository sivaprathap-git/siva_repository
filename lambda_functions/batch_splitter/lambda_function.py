import boto3
import csv
import json
import os
import uuid
import io
import logging
from urllib.parse import unquote_plus

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3 = boto3.client("s3")
sqs = boto3.client("sqs")
dynamodb = boto3.resource("dynamodb")

QUEUE_URL = os.environ["BATCH_QUEUE_URL"]
TABLE_NAME = os.environ["TABLE_NAME"]

table = dynamodb.Table(TABLE_NAME)

BATCH_SIZE = 100


def get_s3_location(event):

    # S3 EventBridge event
    if "detail" in event:
        bucket = event["detail"]["bucket"]["name"]
        key = event["detail"]["object"]["key"]

    # Support direct S3 notification format too
    elif "Records" in event:
        s3_record = event["Records"][0]["s3"]
        bucket = s3_record["bucket"]["name"]
        key = s3_record["object"]["key"]

    # Support local testing
    else:
        bucket = event["bucket"]
        key = event["key"]

    return bucket, unquote_plus(key)


def send_batch(migration_id, batch_number, records):

    message = {
        "migration_id": migration_id,
        "batch_number": batch_number,
        "records": records
    }

    sqs.send_message(
        QueueUrl=QUEUE_URL,
        MessageBody=json.dumps(message)
    )

    logger.info("Batch %s sent to SQS", batch_number)


def lambda_handler(event, context):

    logger.info("Batch Splitter started")

    bucket, key = get_s3_location(event)

    migration_id = str(uuid.uuid4())

    logger.info(
        "Processing s3://%s/%s",
        bucket,
        key
    )

    response = s3.get_object(
        Bucket=bucket,
        Key=key
    )

    csv_content = response["Body"].read().decode("utf-8-sig")

    reader = csv.DictReader(io.StringIO(csv_content))

    batches = []
    current_batch = []

    for record in reader:

        current_batch.append(record)

        if len(current_batch) == BATCH_SIZE:
            batches.append(current_batch)
            current_batch = []

    if current_batch:
        batches.append(current_batch)

    total_batches = len(batches)
    total_records = sum(len(batch) for batch in batches)

    if total_batches == 0:

        logger.info("CSV contains no data records")

        table.put_item(
            Item={
                "migration_id": migration_id,
                "record_id": "_SUMMARY_",
                "status": "COMPLETED_NO_RECORDS",
                "expected_batches": 0,
                "completed_batches": 0,
                "total_records": 0
            }
        )

        return {
            "status": "COMPLETED_NO_RECORDS",
            "migration_id": migration_id
        }

    # Initialize migration tracking BEFORE sending SQS messages
    table.put_item(
        Item={
            "migration_id": migration_id,
            "record_id": "_SUMMARY_",
            "status": "PROCESSING",
            "expected_batches": total_batches,
            "completed_batches": 0,
            "total_records": total_records
        }
    )

    logger.info(
        "Migration %s initialized: %s records, %s batches",
        migration_id,
        total_records,
        total_batches
    )

    # Send batches to SQS
    for batch_number, batch in enumerate(batches, start=1):

        send_batch(
            migration_id,
            batch_number,
            batch
        )

    logger.info(
        "All %s batches submitted to SQS",
        total_batches
    )

    return {
        "status": "PROCESSING",
        "migration_id": migration_id,
        "total_records": total_records,
        "total_batches": total_batches
    }