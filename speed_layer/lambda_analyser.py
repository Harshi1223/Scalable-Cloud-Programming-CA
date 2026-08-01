import time
import csv
import io
import logging
from collections import Counter
from decimal import Decimal
import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

dynamo             = boto3.resource("dynamodb", region_name="us-east-1")
s3_client          = boto3.client("s3", region_name="us-east-1")
speed_raw_table    = dynamo.Table("routewatch-speed-raw")
speed_output_table = dynamo.Table("routewatch-speed-output")
area_table         = dynamo.Table("routewatch-area-status")
operator_table     = dynamo.Table("routewatch-operator-status")

ON_TIME_THRESHOLD = 180
OUTPUT_TTL        = 120
S3_BUCKET         = "routewatch-bucket"

OPERATOR_NAMES = {
    "1":"Dublin Bus","03C":"Go-Ahead Ireland",
    "3":"Go-Ahead Ireland","10000":"Luas","IR":"Irish Rail"
}

IR_ROUTES = {
    "BRAY-HOWTH-I","DUB-BFT-I","DUB-BFT-O","DUB-CORK-O",
    "DUB-DRO/DUN-O","DUB-EUROPORT-I","DUB-GALWAY-O","DUB-LIMERICK-I",
    "DUB-MAYNOOTH-O","DUB-NEN-LIM-I","DUB-PORTLAOIS-O","DUB-SLIGO-O",
    "DUB-TRALEE-O","DUB-WATERFORD-I","DUB-WESTPORT-I"
}

_stop_cache = {}


def assign_district(lat, lon):
    try:
        lat = float(lat)
        lon = float(lon)
    except (ValueError, TypeError):
        return "Greater Dublin"
    if 53.344 <= lat <= 53.358 and -6.264 <= lon <= -6.238: return "Dublin 1"
    if 53.332 <= lat <= 53.344 and -6.264 <= lon <= -6.238: return "Dublin 2"
    if 53.358 <= lat <= 53.378 and -6.238 <= lon <= -6.195: return "Dublin 3"
    if 53.310 <= lat <= 53.344 and -6.240 <= lon <= -6.200: return "Dublin 4"
    if 53.370 <= lat <= 53.395 and -6.210 <= lon <= -6.160: return "Dublin 5"
    if 53.300 <= lat <= 53.332 and -6.295 <= lon <= -6.240: return "Dublin 6"
    if 53.300 <= lat <= 53.325 and -6.325 <= lon <= -6.295: return "Dublin 6W"
    if 53.345 <= lat <= 53.370 and -6.305 <= lon <= -6.260: return "Dublin 7"
    if 53.327 <= lat <= 53.350 and -6.325 <= lon <= -6.260: return "Dublin 8"
    if 53.368 <= lat <= 53.395 and -6.282 <= lon <= -6.238: return "Dublin 9"
    if 53.330 <= lat <= 53.358 and -6.385 <= lon <= -6.330: return "Dublin 10"
    if 53.375 <= lat <= 53.415 and -6.315 <= lon <= -6.265: return "Dublin 11"
    if 53.305 <= lat <= 53.332 and -6.335 <= lon <= -6.278: return "Dublin 12"
    if 53.378 <= lat <= 53.415 and -6.175 <= lon <= -6.055: return "Dublin 13"
    if 53.285 <= lat <= 53.318 and -6.295 <= lon <= -6.235: return "Dublin 14"
    if 53.368 <= lat <= 53.425 and -6.445 <= lon <= -6.335: return "Dublin 15"
    if 53.265 <= lat <= 53.295 and -6.315 <= lon <= -6.260: return "Dublin 16"
    if 53.385 <= lat <= 53.420 and -6.225 <= lon <= -6.160: return "Dublin 17"
    if 53.258 <= lat <= 53.292 and -6.245 <= lon <= -6.168: return "Dublin 18"
    if 53.338 <= lat <= 53.368 and -6.402 <= lon <= -6.348: return "Dublin 20"
    if 53.318 <= lat <= 53.350 and -6.448 <= lon <= -6.378: return "Dublin 22"
    if 53.275 <= lat <= 53.320 and -6.385 <= lon <= -6.305: return "Dublin 24"
    if lat >= 53.415: return "Fingal"
    if lon <= -6.448: return "South Dublin"
    if lat <= 53.258: return "Dun Laoghaire-Rathdown"
    return "Greater Dublin"


def load_stops():
    global _stop_cache
    if _stop_cache:
        return _stop_cache
    try:
        resp    = s3_client.get_object(Bucket=S3_BUCKET, Key="gtfs-static/stops.txt")
        content = resp["Body"].read().decode("utf-8-sig")
        reader  = csv.DictReader(io.StringIO(content))
        for row in reader:
            sid = row.get("stop_id", "").strip()
            try:
                _stop_cache[sid] = assign_district(
                    row.get("stop_lat", 0), row.get("stop_lon", 0)
                )
            except Exception:
                continue
        logger.info("Loaded %d stops", len(_stop_cache))
    except Exception as e:
        logger.error("Failed to load stops: %s", e)
    return _stop_cache


def get_district(record):
    stops = load_stops()
    sid   = str(record.get("stop_id", ""))
    return stops.get(sid, "Greater Dublin")


def get_operator(route_id):
    if route_id in IR_ROUTES:
        return "IR"
    ag = (route_id or "").split(" ")[0]
    return ag if ag else "OTHER"


def get_status(z):
    if z < 1.0: return "ON_TIME"
    if z < 2.0: return "MINOR_DELAY"
    if z < 3.0: return "MAJOR_DELAY"
    return "INCIDENT_LIKELY"


def compute_z(current, mean, stddev):
    return (float(current) - float(mean)) / max(float(stddev), 60.0)


def scan_all():
    items  = []
    kwargs = {}
    while True:
        resp = speed_raw_table.scan(**kwargs)
        items.extend(resp.get("Items", []))
        if not resp.get("LastEvaluatedKey"):
            break
        kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]
    return items


def lambda_handler(_event, _context):
    now         = int(time.time())
    hour_of_day = time.gmtime(now).tm_hour
    day_of_week = time.gmtime(now).tm_wday

    load_stops()
    records = scan_all()
    logger.info("Records: %d", len(records))

    if not records:
        return {"statusCode": 200, "message": "No records"}

    route_stats = {}
    area_stats  = {}
    op_stats    = {}

    for r in records:
        rid      = str(r.get("route_id", "UNKNOWN"))
        delay    = float(r.get("delay_seconds", 0))
        district = get_district(r)
        op_id    = get_operator(rid)

        if rid not in route_stats:
            route_stats[rid] = {
                "delays": [], "areas": [],
                "hour": int(r.get("hour_of_day", hour_of_day)),
                "dow":  int(r.get("day_of_week", day_of_week))
            }
        route_stats[rid]["delays"].append(delay)
        route_stats[rid]["areas"].append(district)

        if district not in area_stats:
            area_stats[district] = {"delays": [], "trips": set()}
        area_stats[district]["delays"].append(delay)
        area_stats[district]["trips"].add(str(r.get("trip_id", "")))

        if op_id in OPERATOR_NAMES:
            if op_id not in op_stats:
                op_stats[op_id] = {"delays": [], "trips": set()}
            op_stats[op_id]["delays"].append(delay)
            op_stats[op_id]["trips"].add(str(r.get("trip_id", "")))

    ttl         = now + OUTPUT_TTL
    routes_done = 0

    for rid, stats in route_stats.items():
        delays = stats["delays"]
        if len(delays) < 2:
            continue
        mean   = sum(delays) / len(delays)
        z      = compute_z(mean, 180.0, 90.0)
        status = get_status(z)
        area   = Counter(stats["areas"]).most_common(1)[0][0] if stats["areas"] else "Greater Dublin"
        try:
            speed_output_table.put_item(Item={
                "route_id":           rid,
                "current_mean_delay": Decimal(str(round(mean, 2))),
                "z_score":            Decimal(str(round(z, 3))),
                "status":             status,
                "record_count":       len(delays),
                "hour_of_day":        stats["hour"],
                "day_of_week":        stats["dow"],
                "area":               area,
                "updated_at":         now,
                "ttl":                ttl,
            })
            routes_done += 1
        except Exception as e:
            logger.error("route %s: %s", rid, e)

    areas_done = 0
    for area, stats in area_stats.items():
        delays        = stats["delays"]
        active_count  = len(stats["trips"])
        delayed_count = sum(1 for d in delays if d > ON_TIME_THRESHOLD)
        on_time_count = len(delays) - delayed_count
        pct           = (delayed_count / max(len(delays), 1)) * 100
        on_time_rate  = (on_time_count / max(len(delays), 1)) * 100
        z             = compute_z(pct, 31.0, 8.0)
        status        = get_status(z)
        try:
            area_table.put_item(Item={
                "area":          area,
                "delayed_count": delayed_count,
                "active_count":  active_count,
                "delayed_pct":   Decimal(str(round(pct, 1))),
                "on_time_rate":  Decimal(str(round(on_time_rate, 1))),
                "z_score":       Decimal(str(round(z, 3))),
                "status":        status,
                "hour_of_day":   hour_of_day,
                "day_of_week":   day_of_week,
                "updated_at":    now,
                "ttl":           ttl,
            })
            areas_done += 1
        except Exception as e:
            logger.error("area %s: %s", area, e)

    ops_done = 0
    for op_id, stats in op_stats.items():
        delays        = stats["delays"]
        delayed_count = sum(1 for d in delays if d > ON_TIME_THRESHOLD)
        on_time_count = len(delays) - delayed_count
        pct           = (delayed_count / max(len(delays), 1)) * 100
        on_time_rate  = (on_time_count / max(len(delays), 1)) * 100
        z             = compute_z(pct, 31.0, 8.0)
        status        = get_status(z)
        try:
            operator_table.put_item(Item={
                "operator_id":   op_id,
                "operator_name": OPERATOR_NAMES[op_id],
                "delayed_count": delayed_count,
                "active_count":  len(stats["trips"]),
                "delayed_pct":   Decimal(str(round(pct, 1))),
                "on_time_rate":  Decimal(str(round(on_time_rate, 1))),
                "z_score":       Decimal(str(round(z, 3))),
                "status":        status,
                "hour_of_day":   hour_of_day,
                "day_of_week":   day_of_week,
                "updated_at":    now,
                "ttl":           ttl,
            })
            ops_done += 1
        except Exception as e:
            logger.error("op %s: %s", op_id, e)

    logger.info("routes=%d areas=%d ops=%d records=%d",
                routes_done, areas_done, ops_done, len(records))
    return {
        "statusCode": 200,
        "routes":     routes_done,
        "areas":      areas_done,
        "operators":  ops_done,
        "records":    len(records)
    }