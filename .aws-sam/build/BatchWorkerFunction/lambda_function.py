import boto3
import json
import os
import logging

logger = logging.getLogger()
logger.setLevel(logging.INFO)

dynamodb = boto3.resource("dynamodb")
dynamodb_client = boto3.client("dynamodb")
lambda_client = boto3.client("lambda")

TABLE_NAME = os.environ["TABLE_NAME"]
FINALIZER_FUNCTION_ARN = os.environ["FINALIZER_FUNCTION_ARN"]

table = dynamodb.Table(TABLE_NAME)


def validate_record(record):
    required_fields = ["id", "name", "price"]

    for field in required_fields:
        if field not in record or record[field] in (None, ""):
            raise ValueError(f"Missing or empty field: {field}")

    return True


def transform_record(record):
    validate_record(record)

    return {
        "product_id": str(record["id"]),
        "product_name": str(record["name"]),
        "product_price": str(record["price"])
    }


def save_records(migration_id, records):
    with table.batch_writer(
        overwrite_by_pkeys=["migration_id", "record_id"]
    ) as batch:

        for record in records:
            transformed = transform_record(record)

            batch.put_item(Item={
                "migration_id": migration_id,
                "record_id": transformed["product_id"],
                "product_id": transformed["product_id"],
                "product_name": transformed["product_name"],
                "product_price": transformed["product_price"],
                "status": "COMPLETED"
            })


def mark_batch_completed(migration_id, batch_number):
    batch_key = f"BATCH#{int(batch_number):06d}"

    try:
        dynamodb_client.transact_write_items(
            TransactItems=[
                {
                    "Put": {
                        "TableName": TABLE_NAME,
                        "Item": {
                            "migration_id": {"S": migration_id},
                            "record_id": {"S": batch_key},
                            "status": {"S": "COMPLETED"}
                        },
                        "ConditionExpression":
                            "attribute_not_exists(record_id)"
                    }
                },
                {
                    "Update": {
                        "TableName": TABLE_NAME,
                        "Key": {
                            "migration_id": {"S": migration_id},
                            "record_id": {"S": "_SUMMARY_"}
                        },
                        "UpdateExpression":
                            "ADD completed_batches :one",
                        "ConditionExpression":
                            "attribute_exists(migration_id) "
                            "AND #status = :processing",
                        "ExpressionAttributeNames": {
                            "#status": "status"
                        },
                        "ExpressionAttributeValues": {
                            ":one": {"N": "1"},
                            ":processing": {"S": "PROCESSING"}
                        }
                    }
                }
            ]
        )

        logger.info("Batch %s marked completed", batch_key)

    except dynamodb_client.exceptions.TransactionCanceledException:
        # A previously completed batch may be delivered again by SQS.
        marker = table.get_item(
            Key={
                "migration_id": migration_id,
                "record_id": batch_key
            },
            ConsistentRead=True
        ).get("Item")

        if marker:
            logger.info("Batch %s was already completed", batch_key)
            return

        raise


def try_start_finalizer(migration_id):
    summary = table.get_item(
        Key={
            "migration_id": migration_id,
            "record_id": "_SUMMARY_"
        },
        ConsistentRead=True
    ).get("Item")

    if not summary:
        raise ValueError("Migration summary not found")

    expected = int(summary.get("expected_batches", 0))
    completed = int(summary.get("completed_batches", 0))

    logger.info(
        "Migration %s: %s of %s batches completed",
        migration_id,
        completed,
        expected
    )

    if expected == 0 or completed != expected:
        return

    # Only one worker can change PROCESSING to FINALIZING.
    try:
        table.update_item(
            Key={
                "migration_id": migration_id,
                "record_id": "_SUMMARY_"
            },
            UpdateExpression="SET #status = :finalizing",
            ConditionExpression=(
                "#status = :processing "
                "AND completed_batches = expected_batches"
            ),
            ExpressionAttributeNames={
                "#status": "status"
            },
            ExpressionAttributeValues={
                ":processing": "PROCESSING",
                ":finalizing": "FINALIZING"
            }
        )

    except dynamodb_client.exceptions.ConditionalCheckFailedException:
        logger.info("Finalizer already started or migration is not ready")
        return

    try:
        response = lambda_client.invoke(
            FunctionName=FINALIZER_FUNCTION_ARN,
            InvocationType="Event",
            Payload=json.dumps({
                "migration_id": migration_id
            }).encode("utf-8")
        )

        if response["StatusCode"] != 202:
            raise RuntimeError("Finalizer invocation was not accepted")

        logger.info("Excel Finalizer invocation accepted")

    except Exception:
        logger.exception("Could not invoke Excel Finalizer")

        # Allow a retried SQS message to try again.
        table.update_item(
            Key={
                "migration_id": migration_id,
                "record_id": "_SUMMARY_"
            },
            UpdateExpression="SET #status = :processing",
            ConditionExpression="#status = :finalizing",
            ExpressionAttributeNames={
                "#status": "status"
            },
            ExpressionAttributeValues={
                ":processing": "PROCESSING",
                ":finalizing": "FINALIZING"
            }
        )

        raise


def process_message(body):
    migration_id = body["migration_id"]
    batch_number = body["batch_number"]
    records = body["records"]

    save_records(migration_id, records)

    mark_batch_completed(migration_id, batch_number)

    try_start_finalizer(migration_id)

    logger.info(
        "Successfully processed batch %s for migration %s",
        batch_number,
        migration_id
    )


def lambda_handler(event, context):
    logger.info("Batch Worker started")

    batch_item_failures = []

    for message in event.get("Records", []):
        message_id = message["messageId"]

        try:
            body = json.loads(message["body"])
            process_message(body)

        except Exception:
            logger.exception(
                "Failed to process SQS message %s",
                message_id
            )

            batch_item_failures.append({
                "itemIdentifier": message_id
            })

    return {
        "batchItemFailures": batch_item_failures
    }