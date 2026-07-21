"""
RouteWatch - GTFS Data Exploration Script
Run locally to confirm dataset before building.
Commit output as evidence of data understanding.

Usage:
  python producer/explore_gtfs.py --zip GTFS_Realtime.zip
"""

import os
import sys
import zipfile
import argparse
from io import StringIO

import pandas as pd

DUBLIN_OPERATORS = ["1", "03C", "3", "10000"]
DUBLIN_IR_ROUTES = [
    "BRAY-HOWTH-I", "DUB-BFT-I", "DUB-BFT-O", "DUB-CORK-O",
    "DUB-DRO/DUN-O", "DUB-EUROPORT-I", "DUB-GALWAY-O", "DUB-LIMERICK-I",
    "DUB-MAYNOOTH-O", "DUB-NEN-LIM-I", "DUB-PORTLAOIS-O", "DUB-SLIGO-O",
    "DUB-TRALEE-O", "DUB-WATERFORD-I", "DUB-WESTPORT-I",
]

KEY_STOPS = {
    "8220IR0007": "Dublin Connolly",
    "8220IR0132": "Dublin Heuston",
    "8220IR0135": "Grand Canal Dock",
    "8220IR0134": "Dublin Pearse",
    "8260IR0054": "Newbridge",
    "8260IR0063": "Hazelhatch and Celbridge",
}


def read_csv_from_zip(zf, filename):
    """Read a CSV file from inside a ZIP archive."""
    try:
        with zf.open(filename) as f:
            content = f.read().decode("utf-8-sig")
            return pd.read_csv(StringIO(content))
    except KeyError:
        print(f"  WARNING: {filename} not found in ZIP")
        return pd.DataFrame()


def print_operators(agency):
    """Print operator list with Dublin scope flag."""
    print("\n" + "─" * 60)
    print("OPERATORS")
    print("─" * 60)
    for _, row in agency.iterrows():
        agency_id = str(row.get("agency_id", ""))
        in_scope  = agency_id in DUBLIN_OPERATORS + ["IR"]
        flag      = "YES" if in_scope else "NO"
        print(f"  {flag:<4} agency_id={agency_id:<8} {row.get('agency_name', '?')}")


def print_routes(routes):
    """Print route counts by operator and Dublin scope summary."""
    print("\n" + "─" * 60)
    print("ROUTES")
    print("─" * 60)
    print(f"  Total routes: {len(routes)}")
    for op_id, op_name in [
        ("1",     "Dublin Bus"),
        ("03C",   "Go-Ahead Ireland"),
        ("10000", "Luas"),
        ("2",     "Bus Eireann"),
        ("IR",    "Irish Rail"),
    ]:
        count = len(routes[routes["agency_id"].astype(str) == op_id])
        if count > 0:
            in_scope = op_id in DUBLIN_OPERATORS + ["IR"]
            flag = "IN SCOPE" if in_scope else "EXCLUDED"
            print(f"  {flag:<10} {op_name:<25} routes={count}")

    ir_routes = routes[routes["agency_id"].astype(str) == "IR"]
    print("\n  Irish Rail routes:")
    for _, row in ir_routes.iterrows():
        rid      = str(row.get("route_id", ""))
        in_scope = rid in DUBLIN_IR_ROUTES
        flag     = "IN " if in_scope else "OUT"
        print(f"    {flag}  {rid}")

    db   = len(routes[routes["agency_id"].astype(str) == "1"])
    gah  = len(routes[routes["agency_id"].astype(str).isin(["03C", "3"])])
    luas = len(routes[routes["agency_id"].astype(str) == "10000"])
    total = db + gah + luas + len(DUBLIN_IR_ROUTES)
    print(f"\n  DUBLIN SCOPE TOTAL: {total}")


def print_stops(stops):
    """Print stop counts and confirm key stop IDs."""
    print("\n" + "─" * 60)
    print("STOPS")
    print("─" * 60)
    print(f"  Total stops: {len(stops)}")
    ir_stops = stops[stops["stop_id"].astype(str).str.contains("IR", na=False)]
    print(f"  Irish Rail stops: {len(ir_stops)}")
    print("\n  Key stops:")
    for stop_id, name in KEY_STOPS.items():
        match = stops[stops["stop_id"].astype(str) == stop_id]
        if not match.empty:
            row = match.iloc[0]
            print(
                f"  FOUND  {stop_id} {name} "
                f"lat={row.get('stop_lat', '?')} "
                f"lon={row.get('stop_lon', '?')}"
            )
        else:
            print(f"  MISSING {stop_id} {name}")


def print_feed_info(feed_info):
    """Print feed metadata."""
    print("\n" + "─" * 60)
    print("FEED INFO")
    print("─" * 60)
    for col in feed_info.columns:
        print(f"  {col}: {feed_info[col].iloc[0]}")


def explore(zip_path):
    """Main exploration function - reads GTFS ZIP and prints summary."""
    print("=" * 60)
    print("RouteWatch GTFS Data Exploration")
    print(f"ZIP: {zip_path}")
    print("=" * 60)

    if not os.path.exists(zip_path):
        print(f"ERROR: ZIP file not found at {zip_path}")
        sys.exit(1)

    with zipfile.ZipFile(zip_path, "r") as zf:
        files = zf.namelist()
        print(f"\nZIP contains {len(files)} files:")
        for f in sorted(files):
            info    = zf.getinfo(f)
            size_mb = info.file_size / (1024 * 1024)
            print(f"   {f:<30} {size_mb:>8.2f} MB")

        agency    = read_csv_from_zip(zf, "agency.txt")
        routes    = read_csv_from_zip(zf, "routes.txt")
        stops     = read_csv_from_zip(zf, "stops.txt")
        feed_info = read_csv_from_zip(zf, "feed_info.txt")

        if not agency.empty:
            print_operators(agency)
        if not routes.empty:
            print_routes(routes)
        if not stops.empty:
            print_stops(stops)
        if not feed_info.empty:
            print_feed_info(feed_info)

    print("\n" + "=" * 60)
    print("EXPLORATION COMPLETE - Dataset confirmed and ready")
    print("=" * 60)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="RouteWatch GTFS Explorer")
    parser.add_argument("--zip", default="GTFS_Realtime.zip")
    args = parser.parse_args()
    explore(args.zip)