"""
RouteWatch - Replay Script for Latency Benchmarking
Reads stored S3 raw records and replays into Kinesis
at configurable speed multipliers for benchmarking.

Usage:
  python replay/replay.py --rate 1
  python replay/replay.py --rate 2
  python replay/replay.py --rate 5
  python replay/replay.py --rate 10
"""

import gzip
import json
import time
import argparse
import logging

import boto3

logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

S3_BUCKET       = "routewatch-bucket"
STREAM_NAME     = "routewatch-stream"
RAW_PREFIX      = "raw/"
BATCH_SIZE      = 500
NORMAL_INTERVAL = 60.0
AWS_REGION      = "us-east-1"

s3_client = boto3.client("s3",      region_name=AWS_REGION)
kinesis   = boto3.client("kinesis", region_name=AWS_REGION)


def list_raw_files(max_files=10):
    """List raw GZIP files from S3 raw prefix."""
    paginator = s3_client.get_paginator("list_objects_v2")
    files     = []
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=RAW_PREFIX):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith((".gz", ".json")):
                files.append(key)
            if len(files) >= max_files:
                return files
    logger.info("Found %d raw files in S3", len(files))
    return files


def read_records_from_s3(s3_key):
    """Read and parse records from one S3 file."""
    response = s3_client.get_object(Bucket=S3_BUCKET, Key=s3_key)
    body     = response["Body"].read()
    try:
        content = gzip.decompress(body).decode("utf-8")
    except (OSError, EOFError):
        content = body.decode("utf-8")
    records = []
    for line in content.strip().split("\n"):
        line = line.strip()
        if line:
            try:
                records.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return records


def push_batch_to_kinesis(records):
    """Push a batch of records to Kinesis. Returns sent, failed counts."""
    kinesis_records = [
        {
            "Data":         json.dumps(r).encode("utf-8"),
            "PartitionKey": r.get("route_id", "UNKNOWN"),
        }
        for r in records
    ]
    response = kinesis.put_records(
        Records=kinesis_records,
        StreamName=STREAM_NAME
    )
    failed = response.get("FailedRecordCount", 0)
    return len(records) - failed, failed


def run_replay(rate_multiplier, max_files=5):
    """
    Replay stored records at configurable speed.
    rate_multiplier=1 is normal 60s interval.
    rate_multiplier=10 is 10x speed 6s interval.
    """
    interval = NORMAL_INTERVAL / rate_multiplier
    logger.info(
        "Starting replay at %dx speed interval=%.1fs",
        rate_multiplier, interval
    )

    files = list_raw_files(max_files=max_files)
    if not files:
        logger.error(
            "No raw files found in S3. "
            "Run the producer first to collect data."
        )
        return

    latencies    = []
    total_sent   = 0
    total_failed = 0

    for s3_key in files:
        logger.info("Reading file: %s", s3_key)
        records = read_records_from_s3(s3_key)
        if not records:
            continue

        for i in range(0, len(records), BATCH_SIZE):
            batch      = records[i:i + BATCH_SIZE]
            start_time = time.time()
            sent, failed = push_batch_to_kinesis(batch)
            latency_ms   = (time.time() - start_time) * 1000
            latencies.append(latency_ms)
            total_sent   += sent
            total_failed += failed
            logger.info(
                "Batch sent=%d failed=%d latency=%.0fms",
                sent, failed, latency_ms
            )
            sleep_time = max(0, interval - (time.time() - start_time))
            time.sleep(sleep_time)

    if latencies:
        avg_latency = sum(latencies) / len(latencies)
        max_latency = max(latencies)
        logger.info("=" * 50)
        logger.info("REPLAY COMPLETE")
        logger.info("Rate multiplier : %dx", rate_multiplier)
        logger.info("Total sent      : %d", total_sent)
        logger.info("Total failed    : %d", total_failed)
        logger.info("Avg latency     : %.0f ms", avg_latency)
        logger.info("Max latency     : %.0f ms", max_latency)
        logger.info("=" * 50)
        logger.info("Add to benchmarks/latency_results.csv:")
        logger.info(
            "%dx,%d,%.0f,%.0f,Replay benchmark",
            rate_multiplier, total_sent, avg_latency, max_latency
        )


def main():
    """Main entry point for replay benchmark script."""
    parser = argparse.ArgumentParser(
        description="RouteWatch Replay Benchmark"
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=1,
        choices=[1, 2, 5, 10],
        help="Speed multiplier 1=normal 2=2x 5=5x 10=10x"
    )
    parser.add_argument(
        "--files",
        type=int,
        default=5,
        help="Number of S3 files to replay default 5"
    )
    args = parser.parse_args()
    run_replay(args.rate, args.files)


if __name__ == "__main__":
    main()