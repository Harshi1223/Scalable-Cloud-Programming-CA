"""
RouteWatch - Lambda Ingest Function
Triggered by Kinesis Data Streams.
Writes each record to DynamoDB speed-raw with TTL.
Atomically updates rolling-stats per route.

Deploy as AWS Lambda function:
  Runtime: Python 3.12
  Handler: lambda_ingest.lambda_handler
  Trigger: Kinesis Data Streams - routewatch-stream
  Batch size: 100
  Parallelisation factor: 2
"""

import json
import time
import base64
import logging
from decimal import Decimal

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

SPEED_RAW_TABLE     = "routewatch-speed-raw"
ROLLING_STATS_TABLE = "routewatch-rolling-stats"
AWS_REGION          = "us-east-1"
TTL_SECONDS         = 600

dynamo              = boto3.resource("dynamodb", region_name=AWS_REGION)
speed_raw_table     = dynamo.Table(SPEED_RAW_TABLE)
rolling_stats_table = dynamo.Table(ROLLING_STATS_TABLE)


def decode_record(kinesis_record):
    """Decode a base64-encoded Kinesis record into a dict."""
    raw_data = base64.b64decode(kinesis_record["data"]).decode("utf-8")
    return json.loads(raw_data)


def write_to_speed_raw(record):
    """Write raw delay record to DynamoDB with TTL for sliding window."""
    now = int(time.time())
    ttl = now + TTL_SECONDS
    sk  = (
        f"{record.get('feed_timestamp', now)}"
        f"#{record.get('stop_id', 'UNKNOWN')}"
    )
    speed_raw_table.put_item(
        Item={
            "route_id":       record.get("route_id", "UNKNOWN"),
            "sk":             sk,
            "trip_id":        record.get("trip_id", ""),
            "stop_id":        record.get("stop_id", ""),
            "stop_sequence":  record.get("stop_sequence", 0),
            "delay_seconds":  Decimal(str(record.get("delay_seconds", 0))),
            "feed_timestamp": record.get("feed_timestamp", now),
            "ingested_at":    record.get("ingested_at", ""),
            "hour_of_day":    record.get("hour_of_day", 0),
            "day_of_week":    record.get("day_of_week", 0),
            "ttl":            ttl,
        }
    )


def update_rolling_stats(record):
    """
    Atomically increment rolling count and sum per route per 60s window.
    Uses DynamoDB ADD expression for thread-safe concurrent updates.
    """
    now        = int(time.time())
    window_key = str(now // 60)
    ttl        = now + 90
    delay      = Decimal(str(record.get("delay_seconds", 0)))
    route_id   = record.get("route_id", "UNKNOWN")

    rolling_stats_table.update_item(
        Key={
            "route_id":   route_id,
            "window_key": window_key,
        },
        UpdateExpression=(
            "ADD delay_sum :d, record_count :one "
            "SET #ttl = if_not_exists(#ttl, :ttl), "
            "hour_of_day = if_not_exists(hour_of_day, :h), "
            "day_of_week = if_not_exists(day_of_week, :dow)"
        ),
        ExpressionAttributeNames={"#ttl": "ttl"},
        ExpressionAttributeValues={
            ":d":   delay,
            ":one": Decimal("1"),
            ":ttl": ttl,
            ":h":   record.get("hour_of_day", 0),
            ":dow": record.get("day_of_week", 0),
        }
    )


def process_record(kinesis_record):
    """Process a single Kinesis record - decode, write to DynamoDB."""
    record = decode_record(kinesis_record["kinesis"])
    write_to_speed_raw(record)
    update_rolling_stats(record)


def lambda_handler(event, _context):
    """
    Main Lambda handler triggered by Kinesis.
    Processes each record in the batch.
    """
    records   = event.get("Records", [])
    processed = 0
    failed    = 0

    for kinesis_record in records:
        try:
            process_record(kinesis_record)
            processed += 1
        except (ValueError, KeyError, TypeError) as e:
            logger.error("Failed to process record: %s", e)
            failed += 1
        except Exception as e:  # pylint: disable=broad-except
            logger.exception("Unexpected error processing record: %s", e)
            failed += 1

    logger.info(
        "Batch complete - processed=%d failed=%d total=%d",
        processed, failed, len(records)
    )
    return {
        "statusCode": 200,
        "processed":  processed,
        "failed":     failed,
    }