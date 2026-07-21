"""
RouteWatch - Producer v1 Test Version
Tests NTA API connection without Kinesis.
Run this first to confirm API key works before touching AWS.

Usage:
  $env:NTA_API_KEY = "your_key_here"
  python producer/producer_v1.py
"""

import os
import time
import logging
from datetime import datetime, timezone

import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

NTA_ENDPOINT  = "https://api.nationaltransport.ie/gtfsr/v2/TripUpdates"
POLL_INTERVAL = 60

DUBLIN_OPERATORS = {"1", "03C", "3", "10000"}
DUBLIN_IR_ROUTES = {
    "BRAY-HOWTH-I", "DUB-BFT-I", "DUB-BFT-O", "DUB-CORK-O",
    "DUB-DRO/DUN-O", "DUB-EUROPORT-I", "DUB-GALWAY-O", "DUB-LIMERICK-I",
    "DUB-MAYNOOTH-O", "DUB-NEN-LIM-I", "DUB-PORTLAOIS-O", "DUB-SLIGO-O",
    "DUB-TRALEE-O", "DUB-WATERFORD-I", "DUB-WESTPORT-I",
}


def get_api_key():
    """Get API key from environment variable for local testing."""
    key = os.environ.get("NTA_API_KEY", "")
    if not key:
        raise ValueError(
            "NTA_API_KEY not set.\n"
            "Run: $env:NTA_API_KEY = 'your_key_here'"
        )
    return key


def fetch_raw(api_key):
    """Fetch raw bytes from NTA feed."""
    response = requests.get(
        NTA_ENDPOINT,
        headers={"x-api-key": api_key},
        timeout=30
    )
    response.raise_for_status()
    return response.content


def parse_protobuf(raw_bytes):
    """Parse protobuf bytes into feed object."""
    from google.transit import gtfs_realtime_pb2  # pylint: disable=import-outside-toplevel
    feed = gtfs_realtime_pb2.FeedMessage()  # pylint: disable=no-member
    feed.ParseFromString(raw_bytes)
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
    """Extract delay records filtered to Dublin routes only."""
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
                "route_id":      route_id,
                "trip_id":       trip.trip.trip_id,
                "stop_id":       stu.stop_id,
                "delay_seconds": delay_seconds,
                "ingested_at":   now.isoformat(),
                "hour_of_day":   now.hour,
                "day_of_week":   now.weekday(),
            })
    return records


def print_summary(records, total_entities):
    """Print a summary of what was received from the feed."""
    delayed = [r for r in records if r["delay_seconds"] > 180]
    on_time = [r for r in records if -60 <= r["delay_seconds"] <= 180]
    routes  = {r["route_id"] for r in records}
    print(f"\n{'─'*50}")
    print(f"Total entities in feed : {total_entities}")
    print(f"Dublin stop updates    : {len(records)}")
    print(f"Unique Dublin routes   : {len(routes)}")
    print(f"On time (under 3 min)  : {len(on_time)}")
    print(f"Delayed (over 3 min)   : {len(delayed)}")
    if delayed:
        print("\nTop 5 most delayed right now:")
        top5 = sorted(
            delayed,
            key=lambda x: x["delay_seconds"],
            reverse=True
        )[:5]
        for r in top5:
            mins = r["delay_seconds"] // 60
            secs = r["delay_seconds"] % 60
            print(f"  Route {r['route_id']:<22} +{mins}m{secs:02d}s")
    print(f"{'─'*50}\n")


def main():
    """Main test loop - prints feed data to console without Kinesis."""
    print("RouteWatch Producer v1 - Test Mode")
    print("No Kinesis - prints to console only")
    print("=" * 50)

    api_key = get_api_key()
    print(f"API key loaded: {api_key[:8]}...")

    poll_count = 0
    while True:
        poll_count += 1
        print(f"\nPoll #{poll_count} - fetching NTA feed...")
        try:
            raw_bytes = fetch_raw(api_key)
            print(f"Received {len(raw_bytes)} bytes")
            feed      = parse_protobuf(raw_bytes)
            print(f"Parsed {len(feed.entity)} entities")
            records   = parse_feed(feed)
            print_summary(records, len(feed.entity))
            print(f"Sleeping {POLL_INTERVAL}s...")
            time.sleep(POLL_INTERVAL)
        except requests.exceptions.HTTPError as e:
            print(f"HTTP error: {e}")
            if e.response.status_code == 401:
                print("Check your NTA API key")
                break
            time.sleep(30)
        except requests.exceptions.ConnectionError as e:
            print(f"Connection error: {e}")
            time.sleep(30)
        except KeyboardInterrupt:
            print("\nStopped by user")
            break
        except Exception as e:  # pylint: disable=broad-except
            print(f"Error: {type(e).__name__}: {e}")
            import traceback  # pylint: disable=import-outside-toplevel
            traceback.print_exc()
            time.sleep(30)


if __name__ == "__main__":
    main()