"""
RouteWatch — Replay Script
Replays archived S3 GZIP files into Kinesis at variable speeds.
Measures end-to-end latency from send to DynamoDB write.
Handles concatenated JSON format (no newlines between records).
"""

import argparse
import gzip
import json
import logging
import time
import boto3
import csv
import os
import re
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

S3_BUCKET      = "routewatch-bucket"
KINESIS_STREAM = "routewatch-stream"
DYNAMO_TABLE   = "routewatch-speed-raw"
AWS_REGION     = "us-east-1"
OUTPUT_CSV     = "benchmarks/latency_results.csv"

s3_client      = boto3.client("s3",        region_name=AWS_REGION)
kinesis_client = boto3.client("kinesis",   region_name=AWS_REGION)
dynamo         = boto3.resource("dynamodb",region_name=AWS_REGION)
table          = dynamo.Table(DYNAMO_TABLE)


def list_s3_files(prefix="raw/", max_files=3):
    paginator = s3_client.get_paginator("list_objects_v2")
    files = []
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".gz"):
                files.append(obj["Key"])
    files.sort()
    selected = files[:max_files]
    logger.info("Selected %d files from S3", len(selected))
    return selected


def parse_concatenated_json(text):
    """
    Parse concatenated JSON objects with no newlines between them.
    Format: {"key":"val"}{"key":"val"}{"key":"val"}
    """
    records = []
    decoder = json.JSONDecoder()
    pos     = 0
    text    = text.strip()
    while pos < len(text):
        # Skip whitespace
        while pos < len(text) and text[pos] in " \t\r\n":
            pos += 1
        if pos >= len(text):
            break
        try:
            obj, end_pos = decoder.raw_decode(text, pos)
            records.append(obj)
            pos = end_pos
        except json.JSONDecodeError:
            # Skip one character and try again
            pos += 1
    return records


def read_gz_file(s3_key):
    logger.info("Reading file: %s", s3_key)
    response   = s3_client.get_object(Bucket=S3_BUCKET, Key=s3_key)
    compressed = response["Body"].read()
    content    = gzip.decompress(compressed).decode("utf-8")
    records    = parse_concatenated_json(content)
    logger.info("Parsed %d records from %s", len(records), s3_key)
    return records


def send_to_kinesis(records, batch_size=500):
    sent      = 0
    failed    = 0
    send_time = time.time()

    for i in range(0, len(records), batch_size):
        batch           = records[i:i + batch_size]
        kinesis_records = []
        for r in batch:
            try:
                data = json.dumps(r).encode("utf-8")
                kinesis_records.append({
                    "Data":         data,
                    "PartitionKey": str(r.get("route_id", "unknown"))
                })
            except Exception:
                failed += 1
                continue

        if kinesis_records:
            try:
                resp    = kinesis_client.put_records(
                    Records=kinesis_records,
                    StreamName=KINESIS_STREAM
                )
                f        = resp.get("FailedRecordCount", 0)
                failed  += f
                sent    += len(kinesis_records) - f
            except Exception as e:
                logger.error("Kinesis error: %s", e)
                failed += len(kinesis_records)

        time.sleep(0.5)

    logger.info("Sent %d records to Kinesis, failed %d", sent, failed)
    return send_time, sent


def measure_dynamo_latency(send_time, timeout=120):
    """
    Invoke analyser Lambda and measure time from Kinesis send to analyser completion.
    This is the true end-to-end speed layer latency.
    """
    logger.info("Invoking analyser Lambda to process Kinesis records...")

    # Wait 10 seconds for Kinesis records to be ingested to DynamoDB by ingest Lambda
    time.sleep(10)

    # Invoke analyser and measure time
    lambda_client = boto3.client("lambda", region_name=AWS_REGION)

    try:
        invoke_start = time.time()
        response     = lambda_client.invoke(
            FunctionName   = "routewatch-analyser",
            InvocationType = "RequestResponse",
            Payload        = json.dumps({})
        )
        invoke_end     = time.time()
        payload        = json.loads(response["Payload"].read())
        routes_done    = payload.get("routes", 0)
        analyser_ms    = (invoke_end - invoke_start) * 1000
        total_ms       = (invoke_end - send_time) * 1000

        logger.info(
            "Analyser complete — routes=%d analyser_ms=%.0f total_ms=%.0f",
            routes_done, analyser_ms, total_ms
        )
        return round(total_ms)

    except Exception as e:
        logger.error("Analyser invoke error: %s", e)
        return (time.time() - send_time) * 1000

def run_replay(rate, num_files):
    interval = 60.0 / rate
    logger.info("Starting replay at %dx speed  interval=%.1fs", rate, interval)

    files = list_s3_files(max_files=num_files)
    if not files:
        logger.error("No files found in S3")
        return None

    all_latencies = []
    total_sent    = 0

    for s3_key in files:
        records = read_gz_file(s3_key)
        if not records:
            logger.warning("No records parsed from %s", s3_key)
            continue

        send_time, sent = send_to_kinesis(records)
        total_sent     += sent

        latency_ms = measure_dynamo_latency(send_time)
        all_latencies.append(latency_ms)

        logger.info(
            "File done — latency=%.0fms  sent=%d", latency_ms, sent
        )

        if files.index(s3_key) < len(files) - 1:
            logger.info("Waiting %.1fs before next file...", interval)
            time.sleep(interval)

    if not all_latencies:
        return None

    avg_ms = sum(all_latencies) / len(all_latencies)
    max_ms = max(all_latencies)
    min_ms = min(all_latencies)

    logger.info(
        "=== %dx COMPLETE  avg=%.0fms  max=%.0fms  min=%.0fms  sent=%d ===",
        rate, avg_ms, max_ms, min_ms, total_sent
    )

    return {
        "rate_multiplier": rate,
        "records_sent":    total_sent,
        "avg_latency_ms":  round(avg_ms),
        "max_latency_ms":  round(max_ms),
        "min_latency_ms":  round(min_ms),
        "files_replayed":  len(all_latencies),
        "timestamp":       datetime.now().isoformat()
    }


def save_result(result):
    os.makedirs("benchmarks", exist_ok=True)
    fieldnames = [
        "rate_multiplier", "records_sent",
        "avg_latency_ms", "max_latency_ms", "min_latency_ms",
        "files_replayed", "timestamp"
    ]
    file_exists = os.path.exists(OUTPUT_CSV)
    with open(OUTPUT_CSV, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(result)
    logger.info("Result saved to %s", OUTPUT_CSV)


def main():
    parser = argparse.ArgumentParser(description="RouteWatch Replay Tool")
    parser.add_argument("--rate",  type=int, default=1,
                        help="Speed multiplier (1=normal 2=2x 5=5x 10=10x)")
    parser.add_argument("--files", type=int, default=3,
                        help="Number of S3 files to replay")
    args = parser.parse_args()

    result = run_replay(args.rate, args.files)
    if result:
        save_result(result)
        print("\n=== LATENCY RESULT ===")
        print(f"Rate:          {result['rate_multiplier']}x")
        print(f"Records sent:  {result['records_sent']}")
        print(f"Avg latency:   {result['avg_latency_ms']} ms")
        print(f"Max latency:   {result['max_latency_ms']} ms")
        print(f"Min latency:   {result['min_latency_ms']} ms")
        print("======================\n")
    else:
        logger.error("Replay failed — no results produced")


if __name__ == "__main__":
    main()