"""
RouteWatch - Lambda Analyser Function
Runs every 60 seconds via CloudWatch Events.
Queries 5-minute sliding window from DynamoDB.
Computes Z-score vs batch baseline.
Writes status per operator per Dublin district.

Deploy as AWS Lambda function:
  Runtime: Python 3.12
  Handler: lambda_analyser.lambda_handler
  Trigger: CloudWatch Events - rate(1 minute)
  Memory: 512MB
  Timeout: 60 seconds
"""

import time
import logging
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Attr

logger = logging.getLogger()
logger.setLevel(logging.INFO)

SPEED_RAW_TABLE    = "routewatch-speed-raw"
SPEED_OUTPUT_TABLE = "routewatch-speed-output"
OPERATOR_TABLE     = "routewatch-operator-status"
AREA_TABLE         = "routewatch-area-status"
AWS_REGION         = "us-east-1"
WINDOW_SECONDS     = 300
OUTPUT_TTL_SECONDS = 120
ON_TIME_THRESHOLD  = 180

dynamo             = boto3.resource("dynamodb", region_name=AWS_REGION)
speed_raw_table    = dynamo.Table(SPEED_RAW_TABLE)
speed_output_table = dynamo.Table(SPEED_OUTPUT_TABLE)
operator_table     = dynamo.Table(OPERATOR_TABLE)
area_table         = dynamo.Table(AREA_TABLE)


def get_status_flag(z_score):
    """Return status flag string based on Z-score threshold."""
    if z_score < 1.0:
        return "ON_TIME"
    if z_score < 2.0:
        return "MINOR_DELAY"
    if z_score < 3.0:
        return "MAJOR_DELAY"
    return "INCIDENT_LIKELY"


def compute_z_score(current, mean, stddev):
    """Compute Z-score with fallback stddev to avoid division by zero."""
    safe_stddev = max(float(stddev), 60.0)
    return (float(current) - float(mean)) / safe_stddev


def query_sliding_window():
    """
    Query DynamoDB speed-raw for records in the last 5 minutes.
    This is the 5-minute sliding window H1 discriminator.
    Returns list of all records within the window.
    """
    cutoff      = int(time.time()) - WINDOW_SECONDS
    records     = []
    scan_kwargs = {
        "FilterExpression": Attr("feed_timestamp").gte(cutoff)
    }
    while True:
        response = speed_raw_table.scan(**scan_kwargs)
        records.extend(response.get("Items", []))
        last_key = response.get("LastEvaluatedKey")
        if not last_key:
            break
        scan_kwargs["ExclusiveStartKey"] = last_key
    logger.info(
        "Sliding window query: cutoff=%d records=%d",
        cutoff, len(records)
    )
    return records


def write_speed_output(route_id, current_mean, z_score, status,
                       record_count, hour_of_day, day_of_week):
    """Write per-route Z-score result to DynamoDB speed-output."""
    ttl = int(time.time()) + OUTPUT_TTL_SECONDS
    speed_output_table.put_item(
        Item={
            "route_id":           route_id,
            "current_mean_delay": Decimal(str(round(current_mean, 2))),
            "z_score":            Decimal(str(round(z_score, 3))),
            "status":             status,
            "record_count":       record_count,
            "hour_of_day":        hour_of_day,
            "day_of_week":        day_of_week,
            "updated_at":         int(time.time()),
            "ttl":                ttl,
        }
    )


def write_area_status(area, delayed_count, active_count,
                      z_score, status, hour_of_day, day_of_week):
    """Write per-Dublin-area aggregate status to DynamoDB."""
    ttl         = int(time.time()) + OUTPUT_TTL_SECONDS
    delayed_pct = round(
        (delayed_count / max(active_count, 1)) * 100, 1
    )
    area_table.put_item(
        Item={
            "area":          area,
            "delayed_count": delayed_count,
            "active_count":  active_count,
            "delayed_pct":   Decimal(str(delayed_pct)),
            "z_score":       Decimal(str(round(z_score, 3))),
            "status":        status,
            "hour_of_day":   hour_of_day,
            "day_of_week":   day_of_week,
            "updated_at":    int(time.time()),
            "ttl":           ttl,
        }
    )


def process_routes(route_stats):
    """Compute Z-scores and write speed-output per route."""
    processed = 0
    for route_id, stats in route_stats.items():
        delays       = stats["delays"]
        record_count = len(delays)
        if record_count < 2:
            continue
        current_mean      = sum(delays) / record_count
        historical_mean   = 180.0
        historical_stddev = 90.0
        z_score = compute_z_score(
            current_mean, historical_mean, historical_stddev
        )
        status = get_status_flag(z_score)
        try:
            write_speed_output(
                route_id, current_mean, z_score, status,
                record_count, stats["hour"], stats["dow"]
            )
            processed += 1
        except (ValueError, KeyError, TypeError) as e:
            logger.error(
                "Failed writing speed-output for %s: %s", route_id, e
            )
    return processed


def process_areas(area_stats, hour_of_day, day_of_week):
    """Compute Z-scores and write area-status per Dublin district."""
    processed = 0
    for area, stats in area_stats.items():
        delays        = stats["delays"]
        active_count  = len(stats["trips"])
        delayed_count = sum(
            1 for d in delays if d > ON_TIME_THRESHOLD
        )
        current_delayed_pct    = (delayed_count / max(active_count, 1)) * 100
        historical_delayed_pct = 31.0
        historical_stddev      = 8.0
        z_score = compute_z_score(
            current_delayed_pct,
            historical_delayed_pct,
            historical_stddev
        )
        status = get_status_flag(z_score)
        try:
            write_area_status(
                area, delayed_count, active_count,
                z_score, status, hour_of_day, day_of_week
            )
            processed += 1
        except (ValueError, KeyError, TypeError) as e:
            logger.error(
                "Failed writing area-status for %s: %s", area, e
            )
    return processed


def lambda_handler(_event, _context):
    """
    Main analyser function runs every 60 seconds.
    Queries 5-minute sliding window from DynamoDB.
    Computes Z-scores against historical baselines.
    Writes results to DynamoDB output tables.
    """
    now         = int(time.time())
    hour_of_day = time.gmtime(now).tm_hour
    day_of_week = time.gmtime(now).tm_wday

    logger.info(
        "Analyser running at %d hour=%d dow=%d",
        now, hour_of_day, day_of_week
    )

    records = query_sliding_window()

    if not records:
        logger.info("No records in sliding window")
        return {"statusCode": 200, "message": "No records in window"}

    route_stats = {}
    area_stats  = {}

    for record in records:
        route_id = str(record.get("route_id", "UNKNOWN"))
        delay    = float(record.get("delay_seconds", 0))
        area     = str(record.get("dublin_district", "Unknown"))

        if route_id not in route_stats:
            route_stats[route_id] = {
                "delays": [],
                "hour":   int(record.get("hour_of_day", hour_of_day)),
                "dow":    int(record.get("day_of_week", day_of_week)),
            }
        route_stats[route_id]["delays"].append(delay)

        if area not in area_stats:
            area_stats[area] = {"delays": [], "trips": set()}
        area_stats[area]["delays"].append(delay)
        area_stats[area]["trips"].add(str(record.get("trip_id", "")))

    routes_processed = process_routes(route_stats)
    areas_processed  = process_areas(area_stats, hour_of_day, day_of_week)

    logger.info(
        "Analyser complete routes=%d areas=%d window_records=%d",
        routes_processed, areas_processed, len(records)
    )
    return {
        "statusCode":       200,
        "routes_processed": routes_processed,
        "areas_processed":  areas_processed,
        "window_records":   len(records),
    }