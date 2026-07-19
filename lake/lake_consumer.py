"""
Optional bonus piece: consumes the same CDC topic Debezium writes to and
lands each change event as a JSON object in MinIO (S3-compatible), under
a date-partitioned key -- the open-source analog of DMS-to-S3 or a Glue
job landing CDC events in a data lake.

Not required for the core "mirroring" demo (that's the JDBC sink into
postgres-mirror). Skip this service if you're short on time; the
Postgres-to-Postgres mirror alone is a complete, convincing demo.
"""

import json
import os
import time
import logging
from datetime import datetime, timezone

import boto3
from botocore.client import Config
from kafka import KafkaConsumer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("lake-consumer")

BOOTSTRAP_SERVERS = os.environ.get("BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("TOPIC", "transit.public.fact_arrival_event")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "transit")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "transit123")
MINIO_BUCKET = os.environ.get("MINIO_BUCKET", "transit-lake")


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket(s3):
    existing = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if MINIO_BUCKET not in existing:
        s3.create_bucket(Bucket=MINIO_BUCKET)
        log.info("Created bucket %s", MINIO_BUCKET)


def connect_consumer_with_retry():
    for attempt in range(30):
        try:
            return KafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP_SERVERS,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id="lake-consumer",
                value_deserializer=lambda v: v.decode("utf-8") if v else None,
            )
        except Exception as exc:
            log.info("Kafka not ready yet (attempt %s): %s", attempt + 1, exc)
            time.sleep(2)
    raise RuntimeError("Could not connect to Redpanda after retries")


def main():
    s3 = get_s3_client()
    ensure_bucket(s3)
    consumer = connect_consumer_with_retry()
    log.info("Consuming %s -> s3://%s/", TOPIC, MINIO_BUCKET)

    for msg in consumer:
        if msg.value is None:
            continue
        now = datetime.now(timezone.utc)
        key = (
            f"arrival_events/dt={now:%Y-%m-%d}/"
            f"{now:%H%M%S}-{msg.partition}-{msg.offset}.json"
        )
        s3.put_object(Bucket=MINIO_BUCKET, Key=key, Body=msg.value.encode("utf-8"))
        log.info("Wrote %s", key)


if __name__ == "__main__":
    main()
