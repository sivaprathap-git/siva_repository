import boto3
import os
import logging
import openpyxl

from openpyxl.styles import Font, PatternFill
from boto3.dynamodb.conditions import Key

logger = logging.getLogger()
logger.setLevel(logging.INFO)

dynamodb = boto3.resource("dynamodb")
s3 = boto3.client("s3")

TABLE_NAME = os.environ["TABLE_NAME"]
OUTPUT_BUCKET = os.environ["OUTPUT_BUCKET"]

table = dynamodb.Table(TABLE_NAME)


def get_migrated_records(migration_id):

    records = []
    last_key = None

    while True:

        query_params = {
            "KeyConditionExpression":
                Key("migration_id").eq(migration_id)
        }

        if last_key:
            query_params["ExclusiveStartKey"] = last_key

        response = table.query(**query_params)

        for item in response.get("Items", []):

            record_id = item.get("record_id", "")

            # Exclude migration tracking records
            if record_id.startswith("BATCH#"):
                continue

            if record_id == "_SUMMARY_":
                continue

            if item.get("status") == "COMPLETED":
                records.append(item)

        last_key = response.get("LastEvaluatedKey")

        if not last_key:
            break

    return records


def create_excel(records, file_path):

    workbook = openpyxl.Workbook()
    worksheet = workbook.active
    worksheet.title = "Migrated Products"

    headers = [
        "product_id",
        "product_name",
        "product_price"
    ]

    worksheet.append(headers)

    for cell in worksheet[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill(
            start_color="1F4E78",
            end_color="1F4E78",
            fill_type="solid"
        )

    for record in records:
        worksheet.append([
            record["product_id"],
            record["product_name"],
            float(record["product_price"])
        ])

    worksheet.column_dimensions["A"].width = 18
    worksheet.column_dimensions["B"].width = 30
    worksheet.column_dimensions["C"].width = 20

    worksheet.freeze_panes = "A2"
    worksheet.auto_filter.ref = worksheet.dimensions

    workbook.save(file_path)


def lambda_handler(event, context):

    migration_id = event["migration_id"]

    logger.info(
        "Excel Finalizer started for %s",
        migration_id
    )

    records = get_migrated_records(migration_id)

    summary = table.get_item(
        Key={
            "migration_id": migration_id,
            "record_id": "_SUMMARY_"
        },
        ConsistentRead=True
    ).get("Item")

    if not summary:
        raise ValueError("Migration summary not found")

    expected = int(summary["expected_batches"])
    completed = int(summary["completed_batches"])

    if completed != expected:
        raise ValueError(
            f"Migration incomplete: {completed}/{expected} batches"
        )

    if len(records) != int(summary["total_records"]):
        raise ValueError(
            f"Record count mismatch: expected "
            f"{summary['total_records']}, got {len(records)}"
        )

    file_path = f"/tmp/{migration_id}_migrated_products.xlsx"

    create_excel(records, file_path)

    output_key = (
        f"migrations/{migration_id}/migrated_products.xlsx"
    )

    s3.upload_file(
        file_path,
        OUTPUT_BUCKET,
        output_key
    )

    # Mark migration completed only after successful S3 upload
    table.update_item(
        Key={
            "migration_id": migration_id,
            "record_id": "_SUMMARY_"
        },
        UpdateExpression="SET #status = :completed",
        ConditionExpression="#status = :finalizing",
        ExpressionAttributeNames={
            "#status": "status"
        },
        ExpressionAttributeValues={
            ":completed": "COMPLETED",
            ":finalizing": "FINALIZING"
        }
    )

    logger.info("Excel uploaded successfully: %s", output_key)

    return {
        "status": "SUCCESS",
        "migration_id": migration_id,
        "total_records": len(records),
        "output_bucket": OUTPUT_BUCKET,
        "output_key": output_key
    }