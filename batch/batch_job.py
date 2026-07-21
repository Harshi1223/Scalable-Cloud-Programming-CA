"""
RouteWatch - PySpark Batch Job for EMR
Reads all raw JSON from S3, joins with GTFS static files,
computes historical delay baselines per operator per Dublin
district per hour per day of week.

Run on EMR:
  spark-submit s3://routewatch-bucket/scripts/batch_job.py
"""

import sys
from datetime import datetime

from pyspark.sql import SparkSession  # pylint: disable=import-error
from pyspark.sql import functions as F  # pylint: disable=import-error
from pyspark.sql.types import (  # pylint: disable=import-error
    StructType, StructField,
    StringType, IntegerType, LongType, DoubleType
)
RAW_S3_PATH       = "s3://routewatch-bucket/raw/"
GTFS_S3_PATH      = "s3://routewatch-bucket/gtfs-static/"
OUTPUT_S3_PATH    = "s3://routewatch-bucket/batch-output/"
AWS_REGION        = "us-east-1"

DUBLIN_OPERATORS = {"1", "03C", "3", "10000"}
DUBLIN_IR_ROUTES = {
    "BRAY-HOWTH-I", "DUB-BFT-I", "DUB-BFT-O", "DUB-CORK-O",
    "DUB-DRO/DUN-O", "DUB-EUROPORT-I", "DUB-GALWAY-O",
    "DUB-LIMERICK-I", "DUB-MAYNOOTH-O", "DUB-NEN-LIM-I",
    "DUB-PORTLAOIS-O", "DUB-SLIGO-O", "DUB-TRALEE-O",
    "DUB-WATERFORD-I", "DUB-WESTPORT-I",
}

RAW_SCHEMA = StructType([
    StructField("route_id",       StringType(),  True),
    StructField("trip_id",        StringType(),  True),
    StructField("stop_id",        StringType(),  True),
    StructField("stop_sequence",  IntegerType(), True),
    StructField("delay_seconds",  IntegerType(), True),
    StructField("feed_timestamp", LongType(),    True),
    StructField("ingested_at",    StringType(),  True),
    StructField("hour_of_day",    IntegerType(), True),
    StructField("day_of_week",    IntegerType(), True),
])


def assign_dublin_district(lat, lon):
    """Assign Dublin postal district based on stop coordinates."""
    if lat is None or lon is None:
        return "Unknown"
    if 53.33 <= lat <= 53.36 and -6.29 <= lon <= -6.24:
        return "Dublin 1"
    if 53.32 <= lat <= 53.34 and -6.29 <= lon <= -6.24:
        return "Dublin 2"
    if 53.36 <= lat <= 53.38 and -6.24 <= lon <= -6.19:
        return "Dublin 3"
    if 53.31 <= lat <= 53.34 and -6.24 <= lon <= -6.20:
        return "Dublin 4"
    if 53.37 <= lat <= 53.40 and -6.21 <= lon <= -6.16:
        return "Dublin 5"
    if 53.30 <= lat <= 53.33 and -6.29 <= lon <= -6.24:
        return "Dublin 6"
    if 53.30 <= lat <= 53.33 and -6.32 <= lon <= -6.29:
        return "Dublin 6W"
    if 53.35 <= lat <= 53.37 and -6.30 <= lon <= -6.26:
        return "Dublin 7"
    if 53.33 <= lat <= 53.35 and -6.32 <= lon <= -6.26:
        return "Dublin 8"
    if 53.37 <= lat <= 53.39 and -6.28 <= lon <= -6.24:
        return "Dublin 9"
    if 53.33 <= lat <= 53.36 and -6.38 <= lon <= -6.33:
        return "Dublin 10"
    if 53.38 <= lat <= 53.41 and -6.31 <= lon <= -6.27:
        return "Dublin 11"
    if 53.31 <= lat <= 53.33 and -6.33 <= lon <= -6.28:
        return "Dublin 12"
    if 53.38 <= lat <= 53.41 and -6.17 <= lon <= -6.06:
        return "Dublin 13"
    if 53.29 <= lat <= 53.32 and -6.29 <= lon <= -6.24:
        return "Dublin 14"
    if 53.37 <= lat <= 53.42 and -6.44 <= lon <= -6.34:
        return "Dublin 15"
    if 53.27 <= lat <= 53.30 and -6.31 <= lon <= -6.26:
        return "Dublin 16"
    if 53.39 <= lat <= 53.42 and -6.22 <= lon <= -6.16:
        return "Dublin 17"
    if 53.26 <= lat <= 53.29 and -6.24 <= lon <= -6.17:
        return "Dublin 18"
    if 53.34 <= lat <= 53.37 and -6.40 <= lon <= -6.35:
        return "Dublin 20"
    if 53.32 <= lat <= 53.35 and -6.44 <= lon <= -6.38:
        return "Dublin 22"
    if 53.28 <= lat <= 53.32 and -6.38 <= lon <= -6.31:
        return "Dublin 24"
    if lat >= 53.40:
        return "Fingal"
    if lon <= -6.44:
        return "South Dublin"
    if lat <= 53.27:
        return "Dun Laoghaire-Rathdown"
    return "Greater Dublin"


def main():
    """Main batch job function."""
    print(f"RouteWatch Batch Job starting at {datetime.now()}")

    spark = SparkSession.builder \
        .appName("RouteWatch-Batch-Baselines") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # ── Read raw delay records from S3 ───────────────────────────────────────
    print("Reading raw records from S3...")
    try:
        raw_df = spark.read.schema(RAW_SCHEMA).json(RAW_S3_PATH)
        total_records = raw_df.count()
        print(f"Total raw records: {total_records}")
        if total_records == 0:
            print("No records found in S3 raw path. Exiting.")
            spark.stop()
            sys.exit(0)
    except (OSError, ValueError) as e:  # pylint: disable=broad-except
        print(f"Error reading raw data: {e}")
        spark.stop()
        sys.exit(1)

    # ── Read GTFS static files ────────────────────────────────────────────────
    print("Reading GTFS static files...")
    routes_df = spark.read.csv(
        GTFS_S3_PATH + "routes.txt",
        header=True, inferSchema=True
    ).select(
        F.col("route_id"),
        F.col("route_short_name"),
        F.col("agency_id").cast(StringType())
    )

    agency_df = spark.read.csv(
        GTFS_S3_PATH + "agency.txt",
        header=True, inferSchema=True
    ).select(
        F.col("agency_id").cast(StringType()),
        F.col("agency_name")
    )

    stops_df = spark.read.csv(
        GTFS_S3_PATH + "stops.txt",
        header=True, inferSchema=True
    ).select(
        F.col("stop_id"),
        F.col("stop_lat").cast(DoubleType()),
        F.col("stop_lon").cast(DoubleType())
    )

    # ── Join with routes and agency ───────────────────────────────────────────
    print("Joining with GTFS static files...")
    enriched = raw_df \
        .join(routes_df, on="route_id", how="left") \
        .join(agency_df, on="agency_id", how="left") \
        .join(stops_df, on="stop_id", how="left")

    # ── Filter to Dublin operators and Irish Rail Dublin routes ───────────────
    dublin_ops    = list(DUBLIN_OPERATORS)
    dublin_ir     = list(DUBLIN_IR_ROUTES)
    dublin_df = enriched.filter(
        F.col("agency_id").isin(dublin_ops) |
        F.col("route_id").isin(dublin_ir)
    )

    # ── Assign Dublin district from stop coordinates ──────────────────────────
    district_udf = F.udf(assign_dublin_district, StringType())
    dublin_df = dublin_df.withColumn(
        "dublin_district",
        district_udf(F.col("stop_lat"), F.col("stop_lon"))
    )

    # ── Compute on-time flag ──────────────────────────────────────────────────
    dublin_df = dublin_df.withColumn(
        "is_on_time",
        F.when(F.col("delay_seconds") <= 180, 1).otherwise(0)
    )

    # ── Aggregate baselines per route per hour per day of week ───────────────
    print("Computing route-level baselines...")
    route_baselines = dublin_df.groupBy(
        "route_id",
        "route_short_name",
        "agency_id",
        "agency_name",
        "hour_of_day",
        "day_of_week"
    ).agg(
        F.avg("delay_seconds").alias("mean_delay_seconds"),
        F.stddev("delay_seconds").alias("stddev_delay_seconds"),
        F.percentile_approx("delay_seconds", 0.85).alias("p85_delay_seconds"),
        (F.sum("is_on_time") * 100.0 / F.count("*")).alias("on_time_rate_pct"),
        F.count("*").alias("record_count")
    ).fillna(0, subset=["stddev_delay_seconds"])

    # ── Aggregate baselines per operator per district per hour per dow ────────
    print("Computing operator-district baselines...")
    operator_baselines = dublin_df.groupBy(
        "agency_id",
        "agency_name",
        "dublin_district",
        "hour_of_day",
        "day_of_week"
    ).agg(
        F.countDistinct("trip_id").alias("avg_active_trips"),
        F.sum(F.when(F.col("delay_seconds") > 180, 1).otherwise(0))
         .alias("avg_delayed_count"),
        F.avg("delay_seconds").alias("mean_delay_seconds"),
        (F.sum("is_on_time") * 100.0 / F.count("*")).alias("on_time_rate_pct"),
        F.count("*").alias("record_count")
    )

    # ── Top 10 most chronically delayed routes ────────────────────────────────
    print("Computing top delayed routes...")
    top_delayed = route_baselines.groupBy(
        "route_id", "route_short_name", "agency_name"
    ).agg(
        F.avg("mean_delay_seconds").alias("overall_mean_delay"),
        F.avg("on_time_rate_pct").alias("overall_on_time_rate"),
        F.sum("record_count").alias("total_records")
    ).orderBy(F.col("overall_mean_delay").desc()).limit(10)

    # ── Write outputs to S3 as Parquet ────────────────────────────────────────
    print("Writing route baselines to S3...")
    route_baselines.write \
        .mode("overwrite") \
        .partitionBy("agency_id") \
        .parquet(OUTPUT_S3_PATH + "route-baselines/")

    print("Writing operator-district baselines to S3...")
    operator_baselines.write \
        .mode("overwrite") \
        .parquet(OUTPUT_S3_PATH + "operator-baselines/")

    print("Writing top delayed routes to S3...")
    top_delayed.write \
        .mode("overwrite") \
        .parquet(OUTPUT_S3_PATH + "top-delayed/")

    print(f"Batch job complete at {datetime.now()}")
    print(f"Route baselines written to {OUTPUT_S3_PATH}route-baselines/")
    print(f"Operator baselines written to {OUTPUT_S3_PATH}operator-baselines/")
    print(f"Top delayed written to {OUTPUT_S3_PATH}top-delayed/")

    spark.stop()


if __name__ == "__main__":
    main()