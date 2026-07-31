import json, time, base64, logging
from decimal import Decimal
import boto3
logger = logging.getLogger()
logger.setLevel(logging.INFO)
dynamo    = boto3.resource("dynamodb", region_name="us-east-1")
speed_raw = dynamo.Table("routewatch-speed-raw")
rolling   = dynamo.Table("routewatch-rolling-stats")
def lambda_handler(event, _context):
    processed = failed = 0
    for kr in event.get("Records", []):
        try:
            r   = json.loads(base64.b64decode(kr["kinesis"]["data"]).decode())
            now = int(time.time())
            sk  = f"{r.get('feed_timestamp',now)}#{r.get('stop_id','X')}"
            speed_raw.put_item(Item={
                "route_id":r.get("route_id","UNKNOWN"),
                "sk":sk,
                "trip_id":r.get("trip_id",""),
                "stop_id":r.get("stop_id",""),
                "stop_sequence":r.get("stop_sequence",0),
                "delay_seconds":Decimal(str(r.get("delay_seconds",0))),
                "feed_timestamp":r.get("feed_timestamp",now),
                "ingested_at":r.get("ingested_at",""),
                "hour_of_day":r.get("hour_of_day",0),
                "day_of_week":r.get("day_of_week",0),
                "ttl":now+600,
            })
            wk = str(now // 60)
            rolling.update_item(
                Key={"route_id":r.get("route_id","UNKNOWN"),"window_key":wk},
                UpdateExpression="ADD delay_sum :d, record_count :one SET #ttl=if_not_exists(#ttl,:ttl)",
                ExpressionAttributeNames={"#ttl":"ttl"},
                ExpressionAttributeValues={
                    ":d":Decimal(str(r.get("delay_seconds",0))),
                    ":one":Decimal("1"),
                    ":ttl":now+90
                }
            )
            processed += 1
        except Exception as e:
            logger.error("error: %s", e)
            failed += 1
    logger.info("processed=%d failed=%d", processed, failed)
    return {"statusCode":200,"processed":processed,"failed":failed}