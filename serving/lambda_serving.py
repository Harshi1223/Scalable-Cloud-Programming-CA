"""
RouteWatch - Lambda Serving Function
Runs every 5 minutes via CloudWatch Events.
Reads DynamoDB speed-output, operator-status, area-status.
Merges all outputs and writes latest.json to S3.

Deploy as AWS Lambda function:
  Runtime: Python 3.12
  Handler: lambda_serving.lambda_handler
  Trigger: CloudWatch Events - rate(5 minutes)
  Memory: 256MB
  Timeout: 30 seconds
"""

import json
import time
import logging
from decimal import Decimal

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

SPEED_OUTPUT_TABLE = "routewatch-speed-output"
OPERATOR_TABLE     = "routewatch-operator-status"
AREA_TABLE         = "routewatch-area-status"
AWS_REGION         = "us-east-1"
S3_BUCKET          = "routewatch-bucket"
OUTPUT_KEY         = "serving-output/latest.json"

dynamo             = boto3.resource("dynamodb", region_name=AWS_REGION)
s3_client          = boto3.client(
    "s3",
    region_name=AWS_REGION,
    config=boto3.session.Config(connect_timeout=5, read_timeout=10)
)
speed_output_table = dynamo.Table(SPEED_OUTPUT_TABLE)
operator_table     = dynamo.Table(OPERATOR_TABLE)
area_table         = dynamo.Table(AREA_TABLE)

OPERATOR_NAMES = {
    "1":     "Dublin Bus",
    "03C":   "Go-Ahead Ireland",
    "3":     "Go-Ahead Ireland",
    "10000": "Luas",
    "IR":    "Irish Rail",
}


def decimal_to_float(obj):
    """Convert Decimal to float for JSON serialisation."""
    if isinstance(obj, Decimal):
        return float(obj)
    raise TypeError(
        f"Object of type {type(obj)} is not JSON serializable"
    )


def scan_table(table):
    """Scan entire DynamoDB table and return all items."""
    items    = []
    response = table.scan()
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        response = table.scan(
            ExclusiveStartKey=response["LastEvaluatedKey"]
        )
        items.extend(response.get("Items", []))
    return items


def get_network_summary(area_items):
    """Compute overall Dublin network summary from area items."""
    total_delayed = sum(
        int(item.get("delayed_count", 0)) for item in area_items
    )
    total_active = sum(
        int(item.get("active_count", 0)) for item in area_items
    )
    delayed_pct    = (total_delayed / max(total_active, 1)) * 100
    historical_pct = 31.2

    if delayed_pct < historical_pct * 1.1:
        network_status = "NORMAL"
    elif delayed_pct < historical_pct * 1.25:
        network_status = "MINOR_DEGRADATION"
    elif delayed_pct < historical_pct * 1.5:
        network_status = "MAJOR_DEGRADATION"
    else:
        network_status = "CRITICAL"

    return {
        "total_active_vehicles": total_active,
        "total_delayed":         total_delayed,
        "delayed_pct":           round(delayed_pct, 1),
        "historical_avg_pct":    historical_pct,
        "network_status":        network_status,
        "generated_at":          int(time.time()),
    }


def build_operator_summary(operator_items):
    """Build operator-level summary list sorted by Z-score."""
    summary = []
    for item in operator_items:
        op_id = str(item.get("operator_id", ""))
        summary.append({
            "operator_id":   op_id,
            "operator_name": OPERATOR_NAMES.get(op_id, op_id),
            "active_count":  int(item.get("active_count", 0)),
            "delayed_count": int(item.get("delayed_count", 0)),
            "delayed_pct":   float(item.get("delayed_pct", 0)),
            "z_score":       float(item.get("z_score", 0)),
            "status":        str(item.get("status", "UNKNOWN")),
            "on_time_rate":  float(item.get("on_time_rate", 0)),
            "hour_of_day":   int(item.get("hour_of_day", 0)),
            "day_of_week":   int(item.get("day_of_week", 0)),
            "updated_at":    int(item.get("updated_at", 0)),
        })
    return sorted(summary, key=lambda x: x["z_score"], reverse=True)


def build_area_summary(area_items):
    """Build Dublin district area summary list sorted by Z-score."""
    summary = []
    for item in area_items:
        summary.append({
            "area":          str(item.get("area", "")),
            "active_count":  int(item.get("active_count", 0)),
            "delayed_count": int(item.get("delayed_count", 0)),
            "delayed_pct":   float(item.get("delayed_pct", 0)),
            "z_score":       float(item.get("z_score", 0)),
            "status":        str(item.get("status", "UNKNOWN")),
            "hour_of_day":   int(item.get("hour_of_day", 0)),
            "day_of_week":   int(item.get("day_of_week", 0)),
            "updated_at":    int(item.get("updated_at", 0)),
        })
    return sorted(summary, key=lambda x: x["z_score"], reverse=True)


def build_route_summary(route_items):
    """Build route-level Z-score summary list sorted by Z-score."""
    summary = []
    for item in route_items:
        summary.append({
            "route_id":           str(item.get("route_id", "")),
            "current_mean_delay": float(item.get("current_mean_delay", 0)),
            "z_score":            float(item.get("z_score", 0)),
            "status":             str(item.get("status", "UNKNOWN")),
            "record_count":       int(item.get("record_count", 0)),
            "hour_of_day":        int(item.get("hour_of_day", 0)),
            "day_of_week":        int(item.get("day_of_week", 0)),
            "updated_at":         int(item.get("updated_at", 0)),
        })
    return sorted(summary, key=lambda x: x["z_score"], reverse=True)


def lambda_handler(_event, _context):
    """
    Main serving function runs every 5 minutes.
    Reads all DynamoDB output tables.
    Builds and writes unified serving JSON to S3.
    """
    logger.info("Serving Lambda starting...")

    operator_items = scan_table(operator_table)
    area_items     = scan_table(area_table)
    route_items    = scan_table(speed_output_table)

    logger.info(
        "Read operators=%d areas=%d routes=%d",
        len(operator_items), len(area_items), len(route_items)
    )

    network_summary  = get_network_summary(area_items)
    operator_summary = build_operator_summary(operator_items)
    area_summary     = build_area_summary(area_items)
    route_summary    = build_route_summary(route_items)

    serving_payload = {
        "generated_at":     int(time.time()),
        "scope":            "Dublin City and County",
        "network_summary":  network_summary,
        "operator_summary": operator_summary,
        "area_summary":     area_summary,
        "routes":           route_summary,
    }

    json_body = json.dumps(
        serving_payload,
        default=decimal_to_float,
        indent=2
    )

    s3_client.put_object(
        Bucket      = S3_BUCKET,
        Key         = OUTPUT_KEY,
        Body        = json_body.encode("utf-8"),
        ContentType = "application/json",
    )

    logger.info(
        "Serving complete wrote %d bytes to s3://%s/%s",
        len(json_body), S3_BUCKET, OUTPUT_KEY
    )

    return {
        "statusCode":    200,
        "bytes_written": len(json_body),
        "operators":     len(operator_summary),
        "areas":         len(area_summary),
        "routes":        len(route_summary),
    }