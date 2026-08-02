"""
RouteWatch — Lambda Analyser
Scans DynamoDB speed-raw, computes Z-score anomaly detection per route,
operator, and Dublin postal district. Writes results to DynamoDB tables.
"""

import csv
import io
import logging
import re
import struct
import time
from collections import Counter
from decimal import Decimal

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

dynamo             = boto3.resource("dynamodb", region_name="us-east-1")
s3_client          = boto3.client("s3",         region_name="us-east-1")
speed_raw_table    = dynamo.Table("routewatch-speed-raw")
speed_output_table = dynamo.Table("routewatch-speed-output")
area_table         = dynamo.Table("routewatch-area-status")
operator_table     = dynamo.Table("routewatch-operator-status")

ON_TIME_THRESHOLD = 180
OUTPUT_TTL        = 120
S3_BUCKET         = "routewatch-bucket"
DEFAULT_MEAN      = 180.0
DEFAULT_STDDEV    = 90.0

OPERATOR_NAMES = {
    "1":     "Dublin Bus",
    "03C":   "Go-Ahead Ireland",
    "3":     "Go-Ahead Ireland",
    "10000": "Luas",
    "IR":    "Irish Rail",
}

IR_ROUTES = {
    # DART
    "BRAY-HOWTH-I", "BRAY-HOWTH-O",
    # Belfast Enterprise
    "DUB-BFT-I", "DUB-BFT-O",
    # Cork
    "DUB-CORK-I", "DUB-CORK-O",
    # Dundalk / Drogheda commuter
    "DUB-DRO/DUN-I", "DUB-DRO/DUN-O",
    # Rosslare Europort
    "DUB-EUROPORT-I", "DUB-EUROPORT-O",
    # Galway
    "DUB-GALWAY-I", "DUB-GALWAY-O",
    # Limerick
    "DUB-LIMERICK-I", "DUB-LIMERICK-O",
    # Limerick via Nenagh
    "DUB-NEN-LIM-I",
    # Maynooth / M3 Parkway / Longford
    "DUB-MAYNOOTH-I", "DUB-MAYNOOTH-O",
    # Kildare Line / Portlaoise
    "DUB-PORTLAOIS-I", "DUB-PORTLAOIS-O",
    # Sligo
    "DUB-SLIGO-I", "DUB-SLIGO-O",
    # Tralee
    "DUB-TRALEE-I", "DUB-TRALEE-O",
    # Waterford
    "DUB-WATERFORD-I", "DUB-WATERFORD-O",
    # Westport / Ballina
    "DUB-WESTPORT-I", "DUB-WESTPORT-O",
}

_stop_cache     = {}
_baseline_cache = {}


def assign_district(lat, lon):
    """
    Assign a Dublin postal district based on stop coordinates.
    Based on the official Dublin postal district master list including
    Charlestown Shopping Centre (Dublin 11), wider Dublin 9 for Santry and
    Drumcondra, Dublin 13 for Clongriffin and Clarehall, and all county areas.
    Order matters — more specific boxes are checked before fallbacks.
    """
    try:
        lat = float(lat)
        lon = float(lon)
    except (ValueError, TypeError):
        return "Greater Dublin"

    # ── NORTHSIDE (odd numbers) ────────────────────────────────────────────

    # Dublin 1 — O'Connell St, Henry St, Abbey St, Parnell Sq, Mountjoy Sq,
    #             Connolly Station, IFSC, Custom House Quay, Amiens St
    if 53.340 <= lat <= 53.362 and -6.268 <= lon <= -6.228:
        return "Dublin 1"

    # Dublin 3 — Clontarf, Fairview, Marino, East Wall, Ballybough,
    #             North Strand, Dollymount, Stony Island
    if 53.350 <= lat <= 53.388 and -6.235 <= lon <= -6.155:
        return "Dublin 3"

    # Dublin 5 — Raheny, Artane, Kilbarrack, Killester, Harmonstown,
    #             Edenmore, Donnycarney east, Foxfield
    if 53.368 <= lat <= 53.415 and -6.200 <= lon <= -6.095:
        return "Dublin 5"

    # Dublin 7 — Phibsborough, Stoneybatter, Smithfield, Cabra,
    #             Grangegorman, Arbour Hill, Broadstone, Navan Rd inner
    if 53.342 <= lat <= 53.378 and -6.330 <= lon <= -6.258:
        return "Dublin 7"

    # Dublin 9 — Drumcondra, Santry, Whitehall, Beaumont, Donnycarney,
    #             Glasnevin east, Griffith Ave, Collins Ave, Larkhill
    # Widened to catch all Bus 41 series stops through Drumcondra
    if 53.352 <= lat <= 53.425 and -6.292 <= lon <= -6.198:
        return "Dublin 9"

    # Dublin 11 — Finglas, Charlestown SC zone, Cappagh, Cardiffsbridge,
    #              Glasnevin Cemetery zone, Ballygall, Poppintree, Sillogue
    if 53.378 <= lat <= 53.448 and -6.372 <= lon <= -6.288:
        return "Dublin 11"

    # Dublin 13 — Howth, Sutton, Baldoyle, Donaghmede, Clongriffin,
    #              Clarehall, Belmayne, Bayside, Portmarnock south
    if 53.362 <= lat <= 53.445 and -6.178 <= lon <= -6.018:
        return "Dublin 13"

    # Dublin 15 — Blanchardstown, Castleknock, Ongar, Tyrrelstown,
    #              Mulhuddart, Clonsilla, Damastown, Ballycoolin
    if 53.362 <= lat <= 53.452 and -6.492 <= lon <= -6.328:
        return "Dublin 15"

    # Dublin 17 — Coolock north/east, Darndale, Priorswood, Balgriffin,
    #              Belcamp, Clonshaugh, Glin, Moatview
    if 53.395 <= lat <= 53.452 and -6.218 <= lon <= -6.110:
        return "Dublin 17"

    # ── SOUTHSIDE (even numbers + 6W) ─────────────────────────────────────

    # Dublin 2 — Grafton St, St Stephen's Green, Merrion Sq, Temple Bar,
    #             Grand Canal Dock, Trinity, Pearse St, Westland Row
    if 53.330 <= lat <= 53.350 and -6.268 <= lon <= -6.228:
        return "Dublin 2"

    # Dublin 4 — Ballsbridge, Donnybrook, Sandymount, Ringsend, Irishtown,
    #             Merrion, Pembroke, Grand Canal Quay south
    if 53.308 <= lat <= 53.348 and -6.252 <= lon <= -6.178:
        return "Dublin 4"

    # Dublin 6 — Ranelagh, Rathmines, Rathgar, Milltown, Dartry,
    #             Palmerston Park
    if 53.292 <= lat <= 53.335 and -6.308 <= lon <= -6.248:
        return "Dublin 6"

    # Dublin 6W — Harold's Cross, Terenure, Kimmage north/west,
    #              Templeogue inner, Greenlea, Fortfield
    if 53.290 <= lat <= 53.330 and -6.352 <= lon <= -6.302:
        return "Dublin 6W"

    # Dublin 8 — Liberties, Kilmainham, Inchicore, Rialto, Portobello,
    #             Fatima, Dolphin's Barn, Heuston Station area
    if 53.325 <= lat <= 53.360 and -6.352 <= lon <= -6.258:
        return "Dublin 8"

    # Dublin 10 — Ballyfermot, Cherry Orchard, Kylemore, Park West
    if 53.322 <= lat <= 53.362 and -6.412 <= lon <= -6.348:
        return "Dublin 10"

    # Dublin 12 — Crumlin, Drimnagh, Walkinstown, Bluebell, Greenhills,
    #              Ballymount, Perrystown, Kimmage west, Lansdowne Valley
    if 53.290 <= lat <= 53.332 and -6.368 <= lon <= -6.295:
        return "Dublin 12"

    # Dublin 14 — Dundrum, Churchtown, Clonskeagh, Goatstown,
    #              Windy Arbour, Roebuck, Nutgrove, Rathfarnham lower
    if 53.272 <= lat <= 53.315 and -6.315 <= lon <= -6.238:
        return "Dublin 14"

    # Dublin 16 — Ballinteer, Knocklyon, Ballyboden, Whitechurch,
    #              Rathfarnham upper, Marlay Park zone, Rockbrook
    if 53.248 <= lat <= 53.292 and -6.352 <= lon <= -6.265:
        return "Dublin 16"

    # Dublin 18 — Sandyford, Leopardstown, Foxrock, Cherrywood, Stepaside,
    #              Kilternan, Shankill, Cabinteely, Carrickmines
    if 53.228 <= lat <= 53.295 and -6.268 <= lon <= -6.128:
        return "Dublin 18"

    # Dublin 20 — Palmerstown, Chapelizod, Strawberry Beds, Phoenix Park west
    if 53.338 <= lat <= 53.372 and -6.442 <= lon <= -6.378:
        return "Dublin 20"

    # Dublin 22 — Clondalkin, Neilstown, Quarryvale, Liffey Valley SC,
    #              Grange Castle, Kingswood commercial, Corkagh
    if 53.310 <= lat <= 53.362 and -6.502 <= lon <= -6.408:
        return "Dublin 22"

    # Dublin 24 — Tallaght, Jobstown, Kilnamanagh, Citywest, Firhouse,
    #              Saggart, Rathcoole, Kiltipper, Old Bawn, Belgard
    if 53.248 <= lat <= 53.322 and -6.438 <= lon <= -6.342:
        return "Dublin 24"

    # ── NON-NUMBERED COUNTY DUBLIN → parent area ───────────────────────────

    # A94 Blackrock — Blackrock, Booterstown, Stillorgan, Monkstown
    if 53.290 <= lat <= 53.322 and -6.210 <= lon <= -6.135:
        return "Dun Laoghaire-Rathdown"

    # A96 Dun Laoghaire — DLR, Dalkey, Killiney, Glenageary, Sallynoggin
    if 53.238 <= lat <= 53.298 and -6.145 <= lon <= -6.062:
        return "Dun Laoghaire-Rathdown"

    # K67 Swords / Kinsealy
    if 53.442 <= lat <= 53.488 and -6.252 <= lon <= -6.155:
        return "Fingal"

    # K36 Malahide / Portmarnock main town
    if 53.440 <= lat <= 53.478 and -6.178 <= lon <= -6.075:
        return "Fingal"

    # K78 Lucan / Adamstown / Dodsboro
    if 53.335 <= lat <= 53.385 and -6.570 <= lon <= -6.488:
        return "South Dublin"

    # ── FINAL FALLBACKS ────────────────────────────────────────────────────

    if lat >= 53.448:
        return "Fingal"

    if lon <= -6.502:
        return "South Dublin"

    if lat <= 53.228:
        return "Dun Laoghaire-Rathdown"

    return "Greater Dublin"


def load_stops():
    """Load stop-to-district mapping from S3 stops.txt into memory cache."""
    global _stop_cache  # noqa: PLW0603
    if _stop_cache:
        return _stop_cache
    try:
        resp    = s3_client.get_object(Bucket=S3_BUCKET, Key="gtfs-static/stops.txt")
        content = resp["Body"].read().decode("utf-8-sig")
        reader  = csv.DictReader(io.StringIO(content))
        for row in reader:
            sid = row.get("stop_id", "").strip()
            if not sid:
                continue
            try:
                _stop_cache[sid] = assign_district(
                    row.get("stop_lat", 0),
                    row.get("stop_lon", 0),
                )
            except (ValueError, TypeError):
                continue
        logger.info("Loaded %d stop districts", len(_stop_cache))
    except Exception as exc:  # noqa: BLE001
        logger.error("Failed to load stops: %s", exc)
    return _stop_cache


def _parse_parquet(data, agency):
    """
    Parse Parquet binary to extract route_id, mean_delay, stddev_delay.
    Uses struct-based byte scanning since pyarrow is not in the Lambda runtime.
    Scans raw bytes for embedded UTF-8 route IDs and adjacent float values.
    """
    rows = []
    try:
        if data[:4] != b"PAR1":
            return rows

        if agency == "IR":
            pattern = rb"(?:BRAY-HOWTH-[IO]|DUB-[A-Z/]+-[IO])"
        elif agency == "10000":
            pattern = rb"10000 (?:RED|GREEN)(?: [a-z])?"
        else:
            pattern = rb"(?:" + agency.encode() + rb" [A-Z0-9]+(?:[A-Z0-9 ]*)"

        route_matches = list(re.finditer(pattern, data))

        float_values = []
        for i in range(0, len(data) - 4, 4):
            try:
                v = struct.unpack_from("<f", data, i)[0]
                if 1.0 <= v <= 1800.0:
                    float_values.append((i, round(v, 2)))
            except struct.error:
                continue

        seen = set()
        for match in route_matches:
            try:
                rid   = match.group(0).decode("utf-8").strip()
                parts = rid.split()
                rid_clean = (parts[0] + " " + parts[1]) if len(parts) >= 2 else rid
                if rid_clean in seen:
                    continue
                seen.add(rid_clean)
                pos    = match.start()
                nearby = sorted(
                    [(abs(fp - pos), fv) for fp, fv in float_values if abs(fp - pos) < 2000]
                )
                mean   = nearby[0][1] if nearby else DEFAULT_MEAN
                stddev = nearby[1][1] if len(nearby) > 1 else DEFAULT_STDDEV
                rows.append({
                    "route_id":     rid_clean,
                    "mean_delay":   mean,
                    "stddev_delay": stddev,
                })
            except (UnicodeDecodeError, IndexError):
                continue

    except Exception as exc:  # noqa: BLE001
        logger.warning("Parquet parse error agency=%s: %s", agency, exc)

    return rows


def load_baselines():
    """
    Load route baselines from EMR Parquet output partitioned by agency_id.
    Reads all five agency partitions and caches in memory.
    Falls back to default mean=180s stddev=90s if unavailable.
    """
    global _baseline_cache  # noqa: PLW0603
    if _baseline_cache:
        return _baseline_cache

    parquet_file = (
        "part-00000-58c7cf95-954b-4a2b-984d-baa7cc73f3b4.c000.snappy.parquet"
    )
    loaded = 0

    for agency in ["1", "03C", "3", "10000", "IR"]:
        key = f"batch-output/route-baselines/agency_id={agency}/{parquet_file}"
        try:
            obj  = s3_client.get_object(Bucket=S3_BUCKET, Key=key)
            data = obj["Body"].read()
            rows = _parse_parquet(data, agency)
            for row in rows:
                route_id = str(row.get("route_id", "")).strip()
                if not route_id:
                    continue
                try:
                    mean   = float(row.get("mean_delay",   DEFAULT_MEAN))
                    stddev = float(row.get("stddev_delay", DEFAULT_STDDEV))
                    stddev = max(stddev, 30.0)
                    _baseline_cache[route_id] = {"mean": mean, "stddev": stddev}
                    loaded += 1
                except (ValueError, TypeError):
                    continue
            logger.info("Baselines agency=%s rows=%d", agency, len(rows))
        except Exception as exc:  # noqa: BLE001
            logger.warning("Could not load baselines agency=%s: %s", agency, exc)

    if loaded > 0:
        logger.info("Total baselines from EMR: %d", loaded)
    else:
        logger.info(
            "No baselines loaded — defaults mean=%.0f stddev=%.0f",
            DEFAULT_MEAN, DEFAULT_STDDEV,
        )
    return _baseline_cache


def get_baseline(route_id):
    """Return (mean, stddev) for a route from EMR baselines or defaults."""
    baselines = load_baselines()
    if route_id in baselines:
        b = baselines[route_id]
        return b["mean"], b["stddev"]
    parts = route_id.split()
    if len(parts) >= 2:
        short = parts[0] + " " + parts[1]
        if short in baselines:
            b = baselines[short]
            return b["mean"], b["stddev"]
    return DEFAULT_MEAN, DEFAULT_STDDEV


def get_district(record):
    """Resolve a stop record to its Dublin postal district."""
    stops = load_stops()
    sid   = str(record.get("stop_id", ""))
    return stops.get(sid, "Greater Dublin")


def get_operator(route_id):
    """Derive operator ID from route_id."""
    if route_id in IR_ROUTES:
        return "IR"
    ag = (route_id or "").split(" ")[0]
    return ag if ag else "OTHER"


def get_status(z):
    """Map Z-score to human-readable status."""
    if z < 1.0:
        return "ON_TIME"
    if z < 2.0:
        return "MINOR_DELAY"
    if z < 3.0:
        return "MAJOR_DELAY"
    return "INCIDENT_LIKELY"


def compute_z(current, mean, stddev):
    """Compute Z-score with a minimum stddev of 30 to avoid division issues."""
    return (float(current) - float(mean)) / max(float(stddev), 30.0)


def scan_all():
    """Full scan of speed_raw_table, handling DynamoDB pagination."""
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
    """Main Lambda entry point — compute Z-scores and write to DynamoDB."""
    now         = int(time.time())
    hour_of_day = time.gmtime(now).tm_hour
    day_of_week = time.gmtime(now).tm_wday

    load_stops()
    load_baselines()

    records = scan_all()
    logger.info("Records: %d  Baselines: %d", len(records), len(_baseline_cache))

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
                "delays":   [],
                "areas":    [],
                "area_set": set(),
                "hour":     int(r.get("hour_of_day", hour_of_day)),
                "dow":      int(r.get("day_of_week",  day_of_week)),
            }
        route_stats[rid]["delays"].append(delay)
        route_stats[rid]["areas"].append(district)
        route_stats[rid]["area_set"].add(district)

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
        mean_current        = sum(delays) / len(delays)
        hist_mean, hist_std = get_baseline(rid)
        z                   = compute_z(mean_current, hist_mean, hist_std)
        status              = get_status(z)
        area                = (
            Counter(stats["areas"]).most_common(1)[0][0]
            if stats["areas"] else "Greater Dublin"
        )
        try:
            speed_output_table.put_item(Item={
                "route_id":           rid,
                "current_mean_delay": Decimal(str(round(mean_current, 2))),
                "historical_mean":    Decimal(str(round(hist_mean,    2))),
                "historical_stddev":  Decimal(str(round(hist_std,     2))),
                "z_score":            Decimal(str(round(z,            3))),
                "status":             status,
                "record_count":       len(delays),
                "hour_of_day":        stats["hour"],
                "day_of_week":        stats["dow"],
                "area":               area,
                "all_areas":          list(stats["area_set"]),
                "updated_at":         now,
                "ttl":                ttl,
            })
            routes_done += 1
        except Exception as exc:  # noqa: BLE001
            logger.error("route %s: %s", rid, exc)

    areas_done = 0
    for area, stats in area_stats.items():
        delays        = stats["delays"]
        delayed_count = sum(1 for d in delays if d > ON_TIME_THRESHOLD)
        on_time_count = len(delays) - delayed_count
        pct           = (delayed_count / max(len(delays), 1)) * 100
        on_time_rate  = (on_time_count / max(len(delays), 1)) * 100
        z             = compute_z(pct, 31.0, 8.0)
        try:
            area_table.put_item(Item={
                "area":          area,
                "delayed_count": delayed_count,
                "active_count":  len(stats["trips"]),
                "delayed_pct":   Decimal(str(round(pct,          1))),
                "on_time_rate":  Decimal(str(round(on_time_rate, 1))),
                "z_score":       Decimal(str(round(z,            3))),
                "status":        get_status(z),
                "hour_of_day":   hour_of_day,
                "day_of_week":   day_of_week,
                "updated_at":    now,
                "ttl":           ttl,
            })
            areas_done += 1
        except Exception as exc:  # noqa: BLE001
            logger.error("area %s: %s", area, exc)

    ops_done = 0
    for op_id, stats in op_stats.items():
        delays        = stats["delays"]
        delayed_count = sum(1 for d in delays if d > ON_TIME_THRESHOLD)
        on_time_count = len(delays) - delayed_count
        pct           = (delayed_count / max(len(delays), 1)) * 100
        on_time_rate  = (on_time_count / max(len(delays), 1)) * 100
        z             = compute_z(pct, 31.0, 8.0)
        try:
            operator_table.put_item(Item={
                "operator_id":   op_id,
                "operator_name": OPERATOR_NAMES[op_id],
                "delayed_count": delayed_count,
                "active_count":  len(stats["trips"]),
                "delayed_pct":   Decimal(str(round(pct,          1))),
                "on_time_rate":  Decimal(str(round(on_time_rate, 1))),
                "z_score":       Decimal(str(round(z,            3))),
                "status":        get_status(z),
                "hour_of_day":   hour_of_day,
                "day_of_week":   day_of_week,
                "updated_at":    now,
                "ttl":           ttl,
            })
            ops_done += 1
        except Exception as exc:  # noqa: BLE001
            logger.error("op %s: %s", op_id, exc)

    logger.info(
        "routes=%d areas=%d ops=%d records=%d baselines=%d",
        routes_done, areas_done, ops_done, len(records), len(_baseline_cache),
    )
    return {
        "statusCode":     200,
        "routes":         routes_done,
        "areas":          areas_done,
        "operators":      ops_done,
        "records":        len(records),
        "baselines_used": len(_baseline_cache),
    }