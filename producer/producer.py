"""
RouteWatch - Producer v2 Full Production Version
Fetches NTA GTFS-RT feed every 60 seconds.
Pushes records to Kinesis Data Streams.
API key fetched from AWS SSM Parameter Store.

Run on EC2:
  nohup python3 producer/producer.py > producer.log 2>&1 &
"""

import json
import time
import logging
from datetime import datetime, timezone

import boto3
import requests
from google.transit import gtfs_realtime_pb2  # pylint: disable=no-member

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

AWS_REGION          = "us-east-1"
KINESIS_STREAM_NAME = "routewatch-stream"
SSM_PARAM_NAME      = "/routewatch/nta-api-key"
NTA_ENDPOINT        = "https://api.nationaltransport.ie/gtfsr/v2/TripUpdates"
POLL_INTERVAL_SECS  = 60

DUBLIN_OPERATORS = {"1", "03C", "3", "10000"}
DUBLIN_IR_ROUTES = {
    "BRAY-HOWTH-I", "DUB-BFT-I", "DUB-BFT-O", "DUB-CORK-O",
    "DUB-DRO/DUN-O", "DUB-EUROPORT-I", "DUB-GALWAY-O", "DUB-LIMERICK-I",
    "DUB-MAYNOOTH-O", "DUB-NEN-LIM-I", "DUB-PORTLAOIS-O", "DUB-SLIGO-O",
    "DUB-TRALEE-O", "DUB-WATERFORD-I", "DUB-WESTPORT-I",
}

_ssm     = boto3.client("ssm",     region_name=AWS_REGION)
_kinesis = boto3.client("kinesis", region_name=AWS_REGION)


def get_api_key():
    """Fetch NTA API key from SSM Parameter Store."""
    response = _ssm.get_parameter(
        Name=SSM_PARAM_NAME,
        WithDecryption=True
    )
    return response["Parameter"]["Value"]


def fetch_feed(api_key):
    """Fetch and parse GTFS-Realtime protobuf feed from NTA."""
    response = requests.get(
        NTA_ENDPOINT,
        headers={"x-api-key": api_key},
        timeout=30
    )
    response.raise_for_status()
    feed = gtfs_realtime_pb2.FeedMessage()  # pylint: disable=no-member
    feed.ParseFromString(response.content)
    return feed


def is_dublin_route(route_id):
    """Return True if route is within Dublin city and county scope."""
    if route_id in DUBLIN_IR_ROUTES:
        return True
    parts = route_id.split(" ")
    if parts and parts[0] in DUBLIN_OPERATORS:
        return True
    return False


def parse_feed(feed):
    """Extract delay records from TripUpdates filtered to Dublin only."""
    records = []
    now = datetime.now(timezone.utc)
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue
        trip     = entity.trip_update
        route_id = trip.trip.route_id
        if not is_dublin_route(route_id):
            continue
        for stu in trip.stop_time_update:
            if stu.HasField("departure") and stu.departure.delay != 0:
                delay_seconds = stu.departure.delay
            elif stu.HasField("arrival") and stu.arrival.delay != 0:
                delay_seconds = stu.arrival.delay
            else:
                delay_seconds = 0
            records.append({
                "route_id":       route_id,
                "trip_id":        trip.trip.trip_id,
                "stop_id":        stu.stop_id,
                "stop_sequence":  stu.stop_sequence,
                "delay_seconds":  delay_seconds,
                "feed_timestamp": feed.header.timestamp,
                "ingested_at":    now.isoformat(),
                "hour_of_day":    now.hour,
                "day_of_week":    now.weekday(),
            })
    return records


def push_to_kinesis(records):
    """Push records to Kinesis in batches of 500."""
    total_sent   = 0
    total_failed = 0
    for i in range(0, len(records), 500):
        batch = records[i:i + 500]
        kinesis_records = [
            {
                "Data":         json.dumps(r).encode("utf-8"),
                "PartitionKey": r["route_id"] or "UNKNOWN",
            }
            for r in batch
        ]
        response     = _kinesis.put_records(
            Records=kinesis_records,
            StreamName=KINESIS_STREAM_NAME,
        )
        failed        = response.get("FailedRecordCount", 0)
        total_sent   += len(batch) - failed
        total_failed += failed
        if failed > 0:
            logger.warning(
                "%d records failed in Kinesis put_records", failed
            )
    return {"sent": total_sent, "failed": total_failed}


def main():
    """Main loop - polls NTA feed every 60 seconds and pushes to Kinesis."""
    logger.info("RouteWatch Producer v2 starting...")
    api_key    = get_api_key()
    logger.info("API key loaded from SSM Parameter Store")
    poll_count = 0
    while True:
        try:
            poll_count += 1
            start   = time.time()
            feed    = fetch_feed(api_key)
            records = parse_feed(feed)
            if records:
                result  = push_to_kinesis(records)
                elapsed = time.time() - start
                logger.info(
                    "Poll #%d | entities=%d | dublin=%d | "
                    "sent=%d | failed=%d | elapsed=%.1fs",
                    poll_count, len(feed.entity), len(records),
                    result["sent"], result["failed"], elapsed
                )
            else:
                logger.info(
                    "Poll #%d | No Dublin records this cycle", poll_count
                )
            elapsed    = time.time() - start
            sleep_time = max(0, POLL_INTERVAL_SECS - elapsed)
            time.sleep(sleep_time)
        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 401:
                logger.error("401 Unauthorized - check SSM parameter")
            else:
                logger.error("HTTP %d: %s", e.response.status_code, e)
            time.sleep(30)
        except requests.exceptions.ConnectionError as e:
            logger.error("Connection error: %s", e)
            time.sleep(30)
        except requests.exceptions.Timeout as e:
            logger.error("Request timed out: %s", e)
            time.sleep(30)
        except KeyboardInterrupt:
            print("\nStopped by user")
            break