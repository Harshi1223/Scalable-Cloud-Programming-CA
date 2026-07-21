# RouteWatch Architecture Overview

## Research Question

Can a cloud-native Lambda architecture on AWS detect and contextualise
anomalous punctuality patterns across Dublin public transport in real time
at operator level and Dublin postal district level by combining
PySpark-computed historical baselines with a 5-minute sliding window
speed layer achieving end-to-end detection latency under 60 seconds?

## Five Layer Architecture

### Layer 1 — Data Source
- NTA GTFS-RT TripUpdates v2 — live feed every 60 seconds
- GTFS Static ZIP — downloaded once, uploaded to S3
- Both required together — live feed has IDs, static has names

### Layer 2 — Ingestion
- EC2 t3.micro in Auto Scaling Group runs Python producer
- Producer polls NTA every 60 seconds, pushes to Kinesis
- Kinesis 1 shard delivers to Lambda and Firehose simultaneously
- Firehose writes to S3 raw archive with time partitioning
- ASG scale-out: CPU above 70% for 2 x 5-minute periods
- ASG scale-in: CPU below 30% for 2 x 5-minute periods
- Cooldown: 300 seconds

### Layer 3 — Batch Layer
- CloudWatch Events triggers EMR step every 6 hours
- PySpark job reads all S3 raw JSON
- Joins with GTFS static files for route names and operator names
- Filters to Dublin city and county operators and stops
- Groups by operator, district, hour of day, day of week
- Computes mean delay, standard deviation, on-time rate
- Writes Parquet to S3 batch-output partitioned by operator
- EMR managed scaling: min 1 max 3 core nodes
- YARN scale-out trigger: pending memory above 75 percent
- YARN scale-in trigger: memory below 25 percent
- Cluster auto-terminates after step

### Layer 4 — Speed Layer
- Lambda Ingest triggered by Kinesis batch size 100
- Writes to DynamoDB speed-raw with TTL 10 minutes
- Atomic ADD to DynamoDB rolling-stats
- Lambda Analyser runs every 60 seconds
- Queries DynamoDB for last 5 minutes — sliding window
- Fetches baseline from S3 batch-output
- Computes Z-score: current minus mean divided by stddev
- Status: below 1 GREEN, 1 to 2 AMBER, 2 to 3 ORANGE, above 3 RED
- Writes to DynamoDB speed-output with TTL 2 minutes

### Layer 5 — Serving Layer
- Lambda Serving runs every 5 minutes
- Reads DynamoDB speed-output and S3 batch-output
- Joins on operator and district
- Writes to S3 serving-output/latest.json
- Athena queries S3 raw archive for Part 3 historical view
- S3 static dashboard reads latest.json every 2 minutes
- Part 1: live view by operator by Dublin district
- Part 3: historical view for any date range user selects

## Auto-Scaling Summary

EC2 ASG: CPU above 70 percent scale-out, below 30 percent scale-in, 300 second cooldown
EMR: YARN memory above 75 percent scale-out, below 25 percent scale-in

## Budget Estimate

Kinesis 1 shard 5 weeks: 5 dollars
EMR 6 benchmark runs Spot: 8 dollars
EC2 producer t3.micro: 0.50 dollars
DynamoDB provisioned: 1.50 dollars
S3 15GB with lifecycle: 0.35 dollars
Lambda Athena CloudWatch: 0.50 dollars
Total: approximately 15.85 dollars within 50 dollar budget

## Dublin Postal Districts in Scope

Dublin 1 through Dublin 24 plus Fingal, South Dublin, Dun Laoghaire-Rathdown
Coordinate mapping from stops.txt latitude and longitude
Dublin city and county boundary: lat 53.22 to 53.47, lon -6.55 to -6.05