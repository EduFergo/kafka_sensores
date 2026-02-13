"""
Kafka Connect S3 Sink Connector
Temperature Sensors → MinIO (JSON)
Partitioned by hour:
temperature-data/year=YYYY/month=MM/day=DD/hour=HH/
"""

import requests
import json
import time

CONNECT_URL = "http://localhost:8083"
CONNECTOR_NAME = "temperature-s3-sink-connector"

connector_config = {
    "name": CONNECTOR_NAME,
    "config": {
        "connector.class": "io.confluent.connect.s3.S3SinkConnector",
        "tasks.max": "1",
        "topics": "temperature-readings",

        # Storage
        "storage.class": "io.confluent.connect.s3.storage.S3Storage",

        # MinIO configuration
        "s3.bucket.name": "temperature-data",
        "s3.region": "us-east-1",
        "store.url": "http://minio:9000",

        # Format → JSON
        "format.class": "io.confluent.connect.s3.format.json.JsonFormat",

        "flush.size": "10",
        "rotate.interval.ms": "60000",

        # 🔥 Time-based partitioning by hour
        "partitioner.class": "io.confluent.connect.storage.partitioner.TimeBasedPartitioner",
        "path.format": "'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH",
        "locale": "en",
        "timezone": "UTC",
        "partition.duration.ms": "3600000",  # 1 hour

        # Timestamp extraction
        "timestamp.extractor": "Record",
        "timestamp.field": "timestamp",

        # Schema settings
        "schema.compatibility": "NONE",
        "key.converter": "org.apache.kafka.connect.storage.StringConverter",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false"
    }
}


def wait_for_connect():
    print("Waiting for Kafka Connect...")
    for _ in range(30):
        try:
            response = requests.get(f"{CONNECT_URL}/connectors")
            if response.status_code == 200:
                print("Kafka Connect ready!")
                return True
        except:
            pass
        time.sleep(5)
    return False


def delete_if_exists():
    response = requests.get(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}")
    if response.status_code == 200:
        print("Deleting existing connector...")
        requests.delete(f"{CONNECT_URL}/connectors/{CONNECTOR_NAME}")
        time.sleep(5)


def create_connector():
    headers = {"Content-Type": "application/json"}
    response = requests.post(
        f"{CONNECT_URL}/connectors",
        headers=headers,
        data=json.dumps(connector_config)
    )

    if response.status_code == 201:
        print("✓ Temperature connector created successfully!")
    else:
        print("✗ Error creating connector")
        print(response.text)


def main():
    if not wait_for_connect():
        return

    delete_if_exists()
    create_connector()


if __name__ == "__main__":
    main()
