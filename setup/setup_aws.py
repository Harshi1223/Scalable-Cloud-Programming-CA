"""
RouteWatch - AWS Setup Script
Creates all required AWS resources in us-east-1.
Run ONCE before starting the producer.

Usage:
  python setup/setup_aws.py
"""

import time
import logging
import boto3
from botocore.exceptions import ClientError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
logger = logging.getLogger(__name__)

REGION      = "us-east-1"
BUCKET_NAME = "routewatch-bucket"
STREAM_NAME = "routewatch-stream"
FIREHOSE    = "routewatch-firehose"

sts      = boto3.client("sts",        region_name=REGION)
s3       = boto3.client("s3",         region_name=REGION)
kinesis  = boto3.client("kinesis",    region_name=REGION)
firehose = boto3.client("firehose",   region_name=REGION)
dynamo   = boto3.client("dynamodb",   region_name=REGION)
ssm      = boto3.client("ssm",        region_name=REGION)
cw       = boto3.client("cloudwatch", region_name=REGION)

ACCOUNT_ID = sts.get_caller_identity()["Account"]


def create_s3_bucket():
    """Create S3 bucket with versioning, website hosting, and lifecycle policy."""
    logger.info("Creating S3 bucket: %s", BUCKET_NAME)
    try:
        s3.create_bucket(Bucket=BUCKET_NAME)
        s3.put_bucket_versioning(
            Bucket=BUCKET_NAME,
            VersioningConfiguration={"Status": "Enabled"}
        )
        s3.put_bucket_website(
            Bucket=BUCKET_NAME,
            WebsiteConfiguration={"IndexDocument": {"Suffix": "index.html"}}
        )
        s3.put_bucket_lifecycle_configuration(
            Bucket=BUCKET_NAME,
            LifecycleConfiguration={
                "Rules": [{
                    "ID":     "MoveRawToIA",
                    "Filter": {"Prefix": "raw/"},
                    "Status": "Enabled",
                    "Transitions": [{
                        "Days":         7,
                        "StorageClass": "STANDARD_IA"
                    }]
                }]
            }
        )
        logger.info("S3 bucket created")
    except ClientError as e:
        if e.response["Error"]["Code"] == "BucketAlreadyOwnedByYou":
            logger.info("S3 bucket already exists")
        else:
            raise


def create_kinesis_stream():
    """Create Kinesis Data Stream with 1 shard."""
    logger.info("Creating Kinesis stream: %s", STREAM_NAME)
    try:
        kinesis.create_stream(StreamName=STREAM_NAME, ShardCount=1)
        waiter = kinesis.get_waiter("stream_exists")
        waiter.wait(StreamName=STREAM_NAME)
        logger.info("Kinesis stream active")
    except ClientError as e:
        if e.response["Error"]["Code"] == "ResourceInUseException":
            logger.info("Kinesis stream already exists")
        else:
            raise


def create_firehose():
    """Create Kinesis Firehose delivery stream to S3."""
    logger.info("Creating Firehose: %s", FIREHOSE)
    role       = f"arn:aws:iam::{ACCOUNT_ID}:role/LabRole"
    stream_arn = f"arn:aws:kinesis:{REGION}:{ACCOUNT_ID}:stream/{STREAM_NAME}"
    bucket_arn = f"arn:aws:s3:::{BUCKET_NAME}"
    try:
        firehose.create_delivery_stream(
            DeliveryStreamName=FIREHOSE,
            DeliveryStreamType="KinesisStreamAsSource",
            KinesisStreamSourceConfiguration={
                "KinesisStreamARN": stream_arn,
                "RoleARN":          role,
            },
            ExtendedS3DestinationConfiguration={
                "RoleARN":   role,
                "BucketARN": bucket_arn,
                "Prefix": (
                    "raw/year=!{timestamp:yyyy}/"
                    "month=!{timestamp:MM}/"
                    "day=!{timestamp:dd}/"
                    "hour=!{timestamp:HH}/"
                ),
                "ErrorOutputPrefix": "raw-errors/",
                "BufferingHints": {
                    "SizeInMBs":         5,
                    "IntervalInSeconds": 60,
                },
                "CompressionFormat": "GZIP",
            }
        )
        logger.info("Firehose created")
    except ClientError as e:
        if e.response["Error"]["Code"] == "ResourceInUseException":
            logger.info("Firehose already exists")
        else:
            raise


def create_dynamodb_tables():
    """Create all five DynamoDB tables with TTL enabled."""
    tables = [
        {
            "name": "routewatch-speed-raw",
            "keys": [
                {"AttributeName": "route_id", "KeyType": "HASH"},
                {"AttributeName": "sk",       "KeyType": "RANGE"},
            ],
            "attrs": [
                {"AttributeName": "route_id", "AttributeType": "S"},
                {"AttributeName": "sk",       "AttributeType": "S"},
            ],
        },
        {
            "name": "routewatch-rolling-stats",
            "keys": [
                {"AttributeName": "route_id",   "KeyType": "HASH"},
                {"AttributeName": "window_key", "KeyType": "RANGE"},
            ],
            "attrs": [
                {"AttributeName": "route_id",   "AttributeType": "S"},
                {"AttributeName": "window_key", "AttributeType": "S"},
            ],
        },
        {
            "name": "routewatch-speed-output",
            "keys": [{"AttributeName": "route_id", "KeyType": "HASH"}],
            "attrs": [{"AttributeName": "route_id", "AttributeType": "S"}],
        },
        {
            "name": "routewatch-operator-status",
            "keys": [{"AttributeName": "operator_id", "KeyType": "HASH"}],
            "attrs": [{"AttributeName": "operator_id", "AttributeType": "S"}],
        },
        {
            "name": "routewatch-area-status",
            "keys": [{"AttributeName": "area", "KeyType": "HASH"}],
            "attrs": [{"AttributeName": "area", "AttributeType": "S"}],
        },
    ]

    for table in tables:
        name = table["name"]
        try:
            dynamo.create_table(
                TableName=name,
                KeySchema=table["keys"],
                AttributeDefinitions=table["attrs"],
                BillingMode="PROVISIONED",
                ProvisionedThroughput={
                    "ReadCapacityUnits":  5,
                    "WriteCapacityUnits": 5,
                }
            )
            logger.info("DynamoDB table created: %s", name)
            time.sleep(3)
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceInUseException":
                logger.info("Table already exists: %s", name)
            else:
                raise
        try:
            dynamo.update_time_to_live(
                TableName=name,
                TimeToLiveSpecification={
                    "Enabled":       True,
                    "AttributeName": "ttl",
                }
            )
            logger.info("TTL enabled on %s", name)
        except ClientError as e:
            logger.warning("TTL warning for %s: %s", name, e)


def create_ssm_parameter():
    """Create SSM parameter placeholder for NTA API key."""
    logger.info("Creating SSM parameter for NTA API key")
    try:
        ssm.put_parameter(
            Name        = "/routewatch/nta-api-key",
            Value       = "REPLACE_WITH_YOUR_NTA_API_KEY",
            Type        = "SecureString",
            Description = "NTA Developer Portal API key for GTFS-RT v2",
            Overwrite   = False,
        )
        logger.info("SSM parameter created - update with your real key")
    except ClientError as e:
        if e.response["Error"]["Code"] == "ParameterAlreadyExists":
            logger.info("SSM parameter already exists")
        else:
            raise


def create_cloudwatch_alarms():
    """Create CloudWatch CPU alarms for EC2 Auto Scaling Group."""
    cw.put_metric_alarm(
        AlarmName          = "routewatch-producer-cpu-high",
        AlarmDescription   = "Scale out when CPU above 70 percent for 2 x 5 min",
        MetricName         = "CPUUtilization",
        Namespace          = "AWS/EC2",
        Statistic          = "Average",
        Period             = 300,
        EvaluationPeriods  = 2,
        Threshold          = 70.0,
        ComparisonOperator = "GreaterThanThreshold",
        Dimensions=[{
            "Name":  "AutoScalingGroupName",
            "Value": "routewatch-producer-asg"
        }],
    )
    cw.put_metric_alarm(
        AlarmName          = "routewatch-producer-cpu-low",
        AlarmDescription   = "Scale in when CPU below 30 percent for 2 x 5 min",
        MetricName         = "CPUUtilization",
        Namespace          = "AWS/EC2",
        Statistic          = "Average",
        Period             = 300,
        EvaluationPeriods  = 2,
        Threshold          = 30.0,
        ComparisonOperator = "LessThanThreshold",
        Dimensions=[{
            "Name":  "AutoScalingGroupName",
            "Value": "routewatch-producer-asg"
        }],
    )
    logger.info("CloudWatch alarms created")


def main():
    """Create all AWS resources for RouteWatch."""
    logger.info("=== RouteWatch AWS Setup Starting ===")
    logger.info("Account: %s | Region: %s", ACCOUNT_ID, REGION)
    create_s3_bucket()
    create_kinesis_stream()
    create_firehose()
    create_dynamodb_tables()
    create_ssm_parameter()
    create_cloudwatch_alarms()
    logger.info("=== Setup Complete ===")
    logger.info("Next: Update SSM with real NTA API key")
    logger.info("Next: Upload GTFS static files to s3://routewatch-bucket/gtfs-static/")
    logger.info("Next: Launch EC2 t3.micro with LabRole and run producer.py")


if __name__ == "__main__":
    main()