"""
RouteWatch — Lambda Serving Function
Reads speed-output, operator-status, area-status from DynamoDB.
Writes unified latest.json to S3 every 5 minutes.
Includes all_areas per route for multi-district dashboard filtering.
"""

import json
import time
import logging
from decimal import Decimal
import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

dynamo             = boto3.resource("dynamodb", region_name="us-east-1")
s3_client          = boto3.client("s3",         region_name="us-east-1")
speed_output_table = dynamo.Table("routewatch-speed-output")
operator_table     = dynamo.Table("routewatch-operator-status")
area_table         = dynamo.Table("routewatch-area-status")

S3_BUCKET  = "routewatch-bucket"
OUTPUT_KEY = "serving-output/latest.json"

OPERATOR_NAMES = {
    "1":"Dublin Bus","03C":"Go-Ahead Ireland",
    "3":"Go-Ahead Ireland","10000":"Luas","IR":"Irish Rail"
}


def decimal_to_float(obj):
    if isinstance(obj, Decimal):
        return float(obj)
    raise TypeError(f"Not serializable: {type(obj)}")


def scan_table(table):
    items  = []
    kwargs = {}
    while True:
        resp = table.scan(**kwargs)
        items.extend(resp.get("Items", []))
        if not resp.get("LastEvaluatedKey"):
            break
        kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
    return items


def get_network_summary(area_items):
    total_delayed = sum(int(i.get("delayed_count", 0)) for i in area_items)
    total_active  = sum(int(i.get("active_count",  0)) for i in area_items)
    pct           = (total_delayed / max(total_active, 1)) * 100
    hist          = 31.2
    if pct < hist * 1.1:    status = "NORMAL"
    elif pct < hist * 1.25: status = "MINOR_DEGRADATION"
    elif pct < hist * 1.5:  status = "MAJOR_DEGRADATION"
    else:                   status = "CRITICAL"
    return {
        "total_active_vehicles": total_active,
        "total_delayed":         total_delayed,
        "delayed_pct":           round(pct, 1),
        "historical_avg_pct":    hist,
        "network_status":        status,
        "generated_at":          int(time.time()),
    }


def build_operator_summary(items):
    seen    = set()
    summary = []
    for item in items:
        op_id = str(item.get("operator_id", ""))
        name  = OPERATOR_NAMES.get(op_id, op_id)
        if name in seen:
            continue
        seen.add(name)
        summary.append({
            "operator_id":   op_id,
            "operator_name": name,
            "active_count":  int(item.get("active_count",  0)),
            "delayed_count": int(item.get("delayed_count", 0)),
            "delayed_pct":   float(item.get("delayed_pct", 0)),
            "on_time_rate":  round(max(0, float(item.get("on_time_rate", 0))), 1),
            "z_score":       float(item.get("z_score",     0)),
            "status":        str(item.get("status",  "UNKNOWN")),
            "hour_of_day":   int(item.get("hour_of_day",   0)),
            "day_of_week":   int(item.get("day_of_week",   0)),
            "updated_at":    int(item.get("updated_at",    0)),
        })
    return sorted(summary, key=lambda x: x["z_score"], reverse=True)


def build_area_summary(items):
    summary = []
    for item in items:
        area = str(item.get("area", ""))
        if not area or area == "Unknown":
            continue
        summary.append({
            "area":          area,
            "active_count":  int(item.get("active_count",  0)),
            "delayed_count": int(item.get("delayed_count", 0)),
            "delayed_pct":   float(item.get("delayed_pct", 0)),
            "on_time_rate":  round(max(0, float(item.get("on_time_rate", 0))), 1),
            "z_score":       float(item.get("z_score",     0)),
            "status":        str(item.get("status",  "UNKNOWN")),
            "hour_of_day":   int(item.get("hour_of_day",   0)),
            "day_of_week":   int(item.get("day_of_week",   0)),
            "updated_at":    int(item.get("updated_at",    0)),
        })
    return sorted(summary, key=lambda x: x["z_score"], reverse=True)


def build_route_summary(items):
    summary = []
    for item in items:
        area      = str(item.get("area", "Greater Dublin"))
        all_areas = list(item.get("all_areas", [area]))
        if not all_areas:
            all_areas = [area]
        summary.append({
            "route_id":           str(item.get("route_id",            "")),
            "current_mean_delay": float(item.get("current_mean_delay",  0)),
            "historical_mean":    float(item.get("historical_mean",   180)),
            "historical_stddev":  float(item.get("historical_stddev",  90)),
            "z_score":            float(item.get("z_score",             0)),
            "status":             str(item.get("status",         "UNKNOWN")),
            "record_count":       int(item.get("record_count",          0)),
            "hour_of_day":        int(item.get("hour_of_day",           0)),
            "day_of_week":        int(item.get("day_of_week",           0)),
            "area":               area,
            "all_areas":          all_areas,
            "updated_at":         int(item.get("updated_at",            0)),
        })
    return sorted(summary, key=lambda x: x["z_score"], reverse=True)


def lambda_handler(_event, _context):
    logger.info("Serving Lambda starting")
    op_items   = scan_table(operator_table)
    area_items = scan_table(area_table)
    rt_items   = scan_table(speed_output_table)
    logger.info("ops=%d areas=%d routes=%d",
                len(op_items), len(area_items), len(rt_items))

    payload = {
        "generated_at":     int(time.time()),
        "scope":            "Dublin City and County",
        "network_summary":  get_network_summary(area_items),
        "operator_summary": build_operator_summary(op_items),
        "area_summary":     build_area_summary(area_items),
        "routes":           build_route_summary(rt_items),
    }

    body = json.dumps(payload, default=decimal_to_float, indent=2)
    s3_client.put_object(
        Bucket=S3_BUCKET, Key=OUTPUT_KEY,
        Body=body.encode("utf-8"),
        ContentType="application/json",
    )
    logger.info("Written %d bytes to s3://%s/%s", len(body), S3_BUCKET, OUTPUT_KEY)
    return {
        "statusCode":    200,
        "bytes_written": len(body),
        "operators":     len(payload["operator_summary"]),
        "areas":         len(payload["area_summary"]),
        "routes":        len(payload["routes"]),
    }