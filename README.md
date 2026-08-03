# RouteWatch — Real-Time Dublin Transport Punctuality Anomaly Detection

**Module:** H9SCP Scalable Cloud Programming  
**Programme:** MSc in Cloud Computing — National College of Ireland  
**Submission:** 4 August 2026  

**Team:**
- Harshitha Sivakumar Rajalakshmi (x25183621)
- Dhakshitha Bomminani Sathish (x25105400)

**Live Dashboard:** http://routewatch-bucket.s3-website-us-east-1.amazonaws.com

---

## What Is This Project

RouteWatch is a real-time public transport punctuality anomaly detection system for Dublin, built on a Lambda architecture on AWS. The idea is simple — instead of just showing whether a bus or train is late, the system checks whether it is more late than usual for this time of day and day of week. It does this by comparing live delay data from the NTA GTFS-Realtime feed against historical baselines computed using PySpark on Amazon EMR.

The system covers 131 active routes across Dublin Bus, Go-Ahead Ireland, Luas, and Irish Rail, and segments results by operator and across 26 Dublin postal districts.

**Research question:** Can a cloud-native Lambda architecture on AWS detect anomalous punctuality patterns across Dublin public transport at operator and postal district level, combining PySpark-computed historical baselines with a 5-minute sliding window speed layer, achieving end-to-end detection latency under 60 seconds?

---

## File Structure

```
Scalable-Cloud-Programming-CA/
│
├── batch/
│   └── batch_job.py              # PySpark job that runs on EMR every 6 hours
│                                 # Reads S3 GZIP archive, computes mean and stddev
│                                 # per route per hour_of_day and day_of_week
│                                 # Writes Parquet output to S3 partitioned by agency_id
│
├── benchmarks/
│   ├── latency_results.csv       # End-to-end latency measurements at 1x 2x 5x 10x
│   ├── speedup_results.csv       # EMR batch speedup T1=159s T2=138s results
│   └── throughput_results.csv    # CloudWatch Kinesis IncomingRecords metrics
│
├── dashboard/
│   └── index.html                # Three-part interactive dashboard hosted on S3
│                                 # Part 1: Live View (operators + 26 district cards)
│                                 # Part 2: Route Detail (Z-scores, filters, descriptions)
│                                 # Part 3: Historical (Athena queries)
│
├── docs/
│   ├── architecture_overview.md  # Architecture notes and design decisions
│   ├── dataset_details.md        # NTA GTFS-RT feed structure and field descriptions
│   └── sample_record.json        # Example DynamoDB speed-raw record
│
├── producer/
│   ├── producer.py               # Main EC2 producer — polls NTA API every 60s
│   │                             # Decodes protobuf, filters Dublin routes,
│   │                             # sends to Kinesis in batches of 500
│   ├── producer_v1.py            # Earlier version kept for reference
│   └── explore_gtfs.py           # Script used to explore GTFS static feed structure
│
├── replay/
│   └── replay.py                 # Benchmark replay script — reads archived S3 GZIP
│                                 # files and replays into Kinesis at 1x 2x 5x 10x
│                                 # speed for latency benchmarking
│
├── serving/
│   └── lambda_serving.py         # Lambda serving function (EventBridge every 5 min)
│                                 # Scans DynamoDB, writes unified latest.json to S3
│
├── setup/
│   └── setup_aws.py              # AWS infrastructure setup — creates all resources
│                                 # S3 bucket, Kinesis stream, DynamoDB tables,
│                                 # Lambda functions, EventBridge rules
│
├── speed_layer/
│   ├── lambda_analyser.py        # Lambda analyser (EventBridge every 60s)
│   │                             # Z-score anomaly detection, district mapping,
│   │                             # loads EMR Parquet baselines at cold start
│   └── lambda_ingest.py          # Lambda ingest (Kinesis trigger)
│                                 # Writes decoded records to DynamoDB speed-raw
│
├── tests/
│   └── test_producer.py          # Unit tests for the producer module
│
├── .gitignore
├── check_luas.py                 # Utility script to check live Luas route IDs in feed
├── requirements.txt              # Python dependencies
├── latest.json                   # Sample serving output for reference
└── README.md
```

---

## How the System Works

### 1. Data Ingestion
The EC2 producer (`producer/producer.py`) runs continuously on a t3.micro instance with systemd managing auto-restart. It polls the NTA GTFS-Realtime TripUpdates v2 API every 60 seconds, decodes the binary protobuf response using `gtfs_realtime_pb2`, and filters to Dublin-relevant records. Records are sent to Kinesis Data Streams in batches of 500 with a 0.5-second pause between batches to stay within the 1,000 records/sec shard limit.

Kinesis Firehose runs in parallel, archiving every record to S3 as GZIP JSON files (310+ files accumulated across the benchmark period).

### 2. Batch Layer
The PySpark job (`batch/batch_job.py`) runs on Amazon EMR every 6 hours triggered by EventBridge. It reads the S3 GZIP archive and computes mean and standard deviation of `delay_seconds` per route, grouped by `hour_of_day` and `day_of_week`. Output is written to S3 as Parquet files partitioned by `agency_id`:

```
s3://routewatch-bucket/batch-output/route-baselines/
    agency_id=1/      ← Dublin Bus
    agency_id=03C/    ← Go-Ahead Ireland
    agency_id=3/      ← Go-Ahead Ireland (alt)
    agency_id=10000/  ← Luas
    agency_id=IR/     ← Irish Rail
```

### 3. Speed Layer
The Lambda analyser (`speed_layer/lambda_analyser.py`) runs every 60 seconds. It scans all records in DynamoDB `speed-raw` (the live 5-minute window), computes the current mean delay per route, and compares it against the EMR baselines using the Z-score formula:

```
Z = (x − μ) / σ
```

Where `x` is the current mean delay, `μ` is the historical mean, and `σ` is the historical standard deviation (minimum 30 seconds). Status is assigned as:

| Z-Score | Status |
|---|---|
| Z < 1.0 | ON_TIME |
| 1.0 ≤ Z < 2.0 | MINOR_DELAY |
| 2.0 ≤ Z < 3.0 | MAJOR_DELAY |
| Z ≥ 3.0 | INCIDENT_LIKELY |

District assignment uses coordinate bounding boxes from the GTFS stops.txt file loaded at cold start from S3. This covers all 26 Dublin postal districts. An `all_areas` list is stored per route for multi-district filtering.

### 4. Serving Layer
Lambda serving (`serving/lambda_serving.py`) runs every 5 minutes, scans the three DynamoDB output tables, and writes a 66,642-byte JSON file to `s3://routewatch-bucket/serving-output/latest.json`. The dashboard fetches this every 2 minutes.

---

## AWS Infrastructure

| Service | Configuration |
|---|---|
| Kinesis Data Streams | `routewatch-stream` — 1 shard |
| Kinesis Firehose | `routewatch-firehose` → S3 raw/ |
| Lambda — ingest | Kinesis trigger, batch=100, parallelisation=2 |
| Lambda — analyser | EventBridge rate(1 minute), 512 MB, 180s timeout |
| Lambda — serving | EventBridge rate(5 minutes), 256 MB |
| DynamoDB | 5 tables — speed-raw (TTL 10min), rolling-stats, speed-output (TTL 2min), operator-status, area-status |
| EC2 | t3.micro, Amazon Linux 2, systemd service |
| EMR | emr-7.8.0, Spark 3.5.4, m4.large nodes |
| S3 | `routewatch-bucket` — raw archive, Parquet baselines, serving output, static dashboard |
| Athena | Tables: raw_delays, route_baselines |
| Systems Manager | `/routewatch/nta-api-key` SecureString |
| CloudWatch | EC2 CPU alarms, Kinesis IncomingRecords |
| EventBridge | 3 rules — analyser (60s), serving (5min), EMR (6hr) |

---

## Benchmark Results

### Latency (all under 60-second target)

| Rate | Records | Avg | Max | Min |
|---|---|---|---|---|
| 1× | 38,580 | 39.8 s | 52.5 s | 15.0 s |
| 2× | 36,580 | 36.0 s | 49.2 s | 14.5 s |
| 5× | 38,580 | 36.3 s | 49.9 s | 14.4 s |
| 10× | 38,580 | 36.1 s | 49.5 s | 14.6 s |

Latency converges at 36–40 seconds regardless of replay speed. The bottleneck is the DynamoDB full-table scan in the Lambda analyser (O(n) in record count), not the Kinesis ingestion rate.

### Throughput

| Metric | Value |
|---|---|
| Baseline | 12,895 rec/min (215 rec/sec) |
| Peak (2× stress test) | 45,122 rec/min (752 rec/sec) |
| Kinesis utilisation at peak | 75.2% of 1,000 rec/sec |
| Total records (2-hr window) | 598,849 |

### EMR Batch Speedup

| Nodes | Time | Speedup | Efficiency |
|---|---|---|---|
| 1 (T1) | 159 s | 1.000× | 100.0% — actual |
| 2 (T2) | 138 s | 1.152× | 57.6% — actual |
| 3 | 124 s | 1.282× | 42.7% — Amdahl p=0.85 |
| 4 | 117 s | 1.364× | 34.1% — Amdahl p=0.85 |

---

## Setup

### Requirements

```
boto3
gtfs-realtime-bindings
protobuf
```

Install with:

```bash
pip install -r requirements.txt
```

### Deploy Lambda Analyser

```bash
cd Scalable-Cloud-Programming-CA
copy speed_layer\lambda_analyser.py lambda_analyser.py
powershell -command "Compress-Archive -Path 'lambda_analyser.py' -DestinationPath 'lambda_analyser.zip' -Force"
aws lambda update-function-code --function-name routewatch-analyser --zip-file fileb://lambda_analyser.zip --region us-east-1
```

### Deploy Dashboard

```bash
aws s3 cp dashboard\index.html s3://routewatch-bucket/index.html --content-type "text/html" --region us-east-1
```

### Run EMR Batch Job

```bash
aws s3 cp batch\batch_job.py s3://routewatch-bucket/scripts/batch_job.py --region us-east-1

aws emr create-cluster --name "routewatch-batch" --release-label emr-7.8.0 \
  --applications Name=Spark --instance-type m4.large --instance-count 2 \
  --use-default-roles --log-uri s3://routewatch-bucket/emr-logs/ \
  --steps Type=Spark,Name="RouteWatch-Batch",ActionOnFailure=TERMINATE_CLUSTER,Args=[s3://routewatch-bucket/scripts/batch_job.py] \
  --auto-terminate --region us-east-1
```

### Check Live Luas Routes in Feed

```bash
python check_luas.py
```

---

## Known Limitations

- The NTA GTFS-RT feed does not publish trip updates for modified services during engineering works. During the Luas Red Line bank holiday engineering works (1–3 August 2026) zero Red Line records appeared in the feed despite trams running. This is an upstream data availability issue.
- The Luas reports very large negative delay values (early arrivals) due to misalignment between static GTFS scheduled times and live service on Sundays and bank holidays.
- The single Kinesis shard limits throughput to 1,000 rec/sec. At 2× replay speed 2,000 records were throttled.
- The DynamoDB full-table scan creates a latency floor of 36–40 seconds regardless of ingestion rate.

---

## References

1. NTA GTFS-Realtime API — https://developer.nationaltransport.ie/
2. Transport for Ireland GTFS Static Data — https://www.transportforireland.ie/transitData/PT_Data.zip
3. N. Marz and J. Warren — Big Data: Principles and Best Practices of Scalable Real-time Data Systems. Manning Publications, 2015.
4. G. M. Amdahl — Validity of the single processor approach to achieving large scale computing capabilities. AFIPS 1967.
