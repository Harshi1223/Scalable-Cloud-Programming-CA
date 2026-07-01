# RouteWatch 

## Real-Time Dublin Public Transport Punctuality Analytics Using Lambda Architecture on AWS

**MSc Cloud Computing — Scalable Cloud Programming CA 2026**
**National College of Ireland**
**Due: 4th August 2026**

---

## Team Members

- Student 1: Harshitha Sivakumar Rajalakshmi
- Student 2: Dhakshitha Bomminani Sathish

---

## Research Question

> **"Can a cloud-native Lambda architecture on AWS detect anomalous punctuality patterns across Dublin public transport in real time — at route, operator, and geographic sub-area level — by combining PySpark-computed historical baselines with a 5-minute sliding window speed layer, achieving end-to-end detection latency under 60 seconds?"**

---

## What RouteWatch Does

RouteWatch is **not** just another live delay tracker. TFI Live and Google Maps already show raw delay numbers. RouteWatch answers a fundamentally different question:

> Is this route performing **unusually** late right now — compared to how it normally performs at this exact time?

A bus running 8 minutes late is **normal** for some routes at rush hour. The same delay on a usually-reliable route means something is **actively wrong**. RouteWatch detects the difference using:

- **Batch layer** — PySpark on EMR computes historical mean delay and standard deviation per route per hour per day of week
- **Speed layer** — AWS Lambda computes live Z-scores every 60 seconds using a 5-minute sliding window
- **Serving layer** — merges both into a unified dashboard showing route, operator, and area-level status

---

## Dataset

| Source | URL | Type | Refresh |
|---|---|---|---|
| NTA GTFS-Realtime TripUpdates | `https://api.nationaltransport.ie/gtfsr/v2/TripUpdates` | Live feed | Every 60 seconds |
| GTFS Static Schedule | `https://www.transportforireland.ie/transitData/Data/GTFS_Realtime.zip` | Static ZIP | Annually |
| API Key Registration | `https://developer.nationaltransport.ie` | Portal | One-time |

**Coverage:** 169 Dublin routes across 4 operators
- Dublin Bus: 114 routes
- Go-Ahead Ireland: 38 routes
- Luas: Red Line + Green Line
- Irish Rail: 15 Dublin-connected routes (DART, Commuter, Intercity)

**Licence:** GTFS data © National Transport Authority, licensed under CC BY 4.0

---

## Architecture Overview

```
NTA GTFS-RT Feed (every 60s)
         │
         ▼
EC2 Producer (Python, Auto Scaling Group)
         │
         ▼
Kinesis Data Streams (1 shard)
    ├────────────────────────┐
    │ (Lambda trigger)        │ (Firehose)
    ▼                         ▼
Lambda: Ingest            S3 raw/ archive
DynamoDB speed-raw (TTL)       │
DynamoDB rolling-stats          │ (every 6 hrs)
    │                           ▼
    │                    EMR PySpark Batch Job
    │                    S3 batch-output/
    │ (every 60s)              │
    ▼                          │
Lambda: Analyser ←─────────────┘
5-min sliding window
Z-score vs baseline
DynamoDB speed-output
    │
    ▼ (every 5 min)
Lambda: Serving
S3 serving-output/latest.json
    │
    ▼ (every 2 min)
S3 Static Dashboard
```

---

## Three Levels of Insight

**Level 1 — Route level:** Z-score per route, updated every 60 seconds
**Level 2 — Operator level:** Dublin Bus, Go-Ahead, Luas, Irish Rail vs their baselines
**Level 3 — Area level:** City Centre, North Dublin, South Dublin, West Dublin

---

## Project Structure

```
routewatch/
├── README.md
├── requirements.txt
├── .gitignore
├── docs/
│   ├── architecture_overview.md
│   ├── dataset_details.md
│   ├── sample_record.json
│   └── layer_diagrams/
├── producer/
│   ├── producer.py          # EC2 GTFS-RT poller → Kinesis
│   └── explore_gtfs.py      # Day 1-2: data exploration script
├── batch/
│   └── batch_job.py         # PySpark job for EMR
├── speed_layer/
│   ├── lambda_ingest.py     # Kinesis trigger → DynamoDB
│   └── lambda_analyser.py   # Scheduled → 5-min window → Z-score
├── serving/
│   └── lambda_serving.py    # Merges batch + speed → S3 JSON
├── dashboard/
│   └── index.html           # S3 static website
├── replay/
│   └── replay.py            # Benchmark stress testing
├── setup/
│   └── setup_aws.py         # One-shot AWS resource creation
├── benchmarks/
│   ├── speedup_results.csv
│   ├── latency_results.csv
│   └── throughput_results.csv
└── tests/
    ├── test_producer.py
    ├── test_batch.py
    └── test_speed_layer.py
```

---

## Setup Instructions

### Step 1 — Clone the repository
```bash
git clone https://github.com/YOUR_USERNAME/routewatch.git
cd routewatch
pip install -r requirements.txt
```

### Step 2 — Register for NTA API key
Go to `https://developer.nationaltransport.ie`, register, subscribe to GTFS-Realtime API v2, copy your primary key.

### Step 3 — Download GTFS Static schedule
```bash
curl -o gtfs.zip https://www.transportforireland.ie/transitData/Data/GTFS_Realtime.zip
unzip gtfs.zip -d gtfs_static/
```

### Step 4 — Configure AWS (us-east-1 only)
```bash
python setup/setup_aws.py
# Then update SSM with your real API key:
aws ssm put-parameter \
  --name /routewatch/nta-api-key \
  --value "YOUR_KEY_HERE" \
  --type SecureString \
  --overwrite \
  --region us-east-1
```

### Step 5 — Upload GTFS static files to S3
```bash
aws s3 cp gtfs_static/routes.txt   s3://routewatch-bucket/gtfs-static/
aws s3 cp gtfs_static/agency.txt   s3://routewatch-bucket/gtfs-static/
aws s3 cp gtfs_static/stops.txt    s3://routewatch-bucket/gtfs-static/
aws s3 cp gtfs_static/trips.txt    s3://routewatch-bucket/gtfs-static/
aws s3 cp gtfs_static/stop_times.txt s3://routewatch-bucket/gtfs-static/
aws s3 cp gtfs_static/calendar.txt s3://routewatch-bucket/gtfs-static/
```

### Step 6 — Start the producer on EC2
```bash
pip install -r requirements.txt
nohup python producer/producer.py > producer.log 2>&1 &
```

### Step 7 — Deploy Lambda functions
- **Lambda Ingest:** `speed_layer/lambda_ingest.py` — Trigger: Kinesis, batch size 100
- **Lambda Analyser:** `speed_layer/lambda_analyser.py` — Trigger: CloudWatch Events rate(1 minute)
- **Lambda Serving:** `serving/lambda_serving.py` — Trigger: CloudWatch Events rate(5 minutes)

### Step 8 — Run batch job on EMR
```bash
aws s3 cp batch/batch_job.py s3://routewatch-bucket/scripts/
# Create EMR cluster in console with auto-terminate
# Submit step: spark-submit s3://routewatch-bucket/scripts/batch_job.py
```

### Step 9 — View dashboard
Open: `http://routewatch-bucket.s3-website-us-east-1.amazonaws.com`

---

## Benchmark Results

### Speedup (Batch Layer — EMR Worker Nodes)

| Worker Nodes | Time (seconds) | Speedup |
|---|---|---|
| 1 | TBD | 1.0x |
| 2 | TBD | TBD |
| 3 | TBD | TBD |

### Latency (Speed Layer — Ingestion Rate)

| Rate | Avg Latency (ms) | Max Latency (ms) |
|---|---|---|
| 1x normal | TBD | TBD |
| 2x | TBD | TBD |
| 5x | TBD | TBD |
| 10x | TBD | TBD |

---

## Auto-Scaling Configuration

| Layer | Service | Scale-Out | Scale-In | Cooldown |
|---|---|---|---|---|
| Ingestion | EC2 ASG | CPU > 70% for 2×5min | CPU < 30% | 300s |
| Batch | EMR Managed | YARN memory > 75% | YARN < 25% | 10min |

---

## Cost Estimate (AWS Learner Lab — $50 budget)

| Service | Estimated Cost |
|---|---|
| Kinesis (1 shard, 2 weeks) | ~$5.00 |
| EMR (6 benchmark runs) | ~$8.00 |
| EC2 producer | ~$0.50 |
| DynamoDB (provisioned) | ~$1.50 |
| S3 (15GB over 5 weeks) | ~$0.35 |
| Lambda, Athena, CloudWatch | ~$0.50 |
| **Total** | **~$15.85** |

---

## Demo Video
[Link to be added after recording]

## IEEE Paper
[Link to be added after submission]

---

## References

1. N. Marz and J. Warren, *Big Data*, Manning Publications, 2015.
2. Amazon Web Services, "Amazon Kinesis Data Streams Developer Guide," 2024.
3. M. Zaharia et al., "Discretized Streams," ACM SOSP, 2013.
4. National Transport Authority, "GTFS-Realtime API v2," developer.nationaltransport.ie, 2025.
5. Google, "GTFS Realtime Reference," developers.google.com/transit/gtfs-realtime, 2024.

---

*GTFS static schedule and GTFS-Realtime feed data © National Transport Authority, licensed under Creative Commons Attribution 4.0 International (CC BY 4.0)*
