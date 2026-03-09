"""
Kafka Connect S3 Sink Connector
Humidity Sensors → MinIO (CSV)
No partitioning - single location
"""

import requests
import json
import time

CONNECT_URL = "http://localhost:8083"
CONNECTOR_NAME = "humidity-s3-sink-connector-partitioned"

connector_config = {
    "name": CONNECTOR_NAME,
    "config": {
        "connector.class": "io.confluent.connect.s3.S3SinkConnector",
        "tasks.max": "1",
        "topics": "humidity-sensors",
        "s3.bucket.name": "humidity-data",
        "s3.region": "us-east-1",
        "store.url": "http://minio:9000",
        "storage.class": "io.confluent.connect.s3.storage.S3Storage",
        "format.class": "io.confluent.connect.s3.format.json.JsonFormat",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
        "key.converter": "org.apache.kafka.connect.storage.StringConverter",
        "flush.size": "1",
        
        # --- NUEVA CONFIGURACIÓN DE PARTICIONADO POR TIEMPO ---
        "partitioner.class": "io.confluent.connect.storage.partitioner.TimeBasedPartitioner",
        # Formato de carpetas compatible con Spark (Hive Style)
        "path.format": "'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH",
        # Usamos el reloj del sistema para decidir en qué carpeta cae el dato
        "timestamp.extractor": "Wallclock",
        "partition.duration.ms": "3600000", # 1 hora por carpeta
        "timezone": "UTC",
        "locale": "en-US",
        # ------------------------------------------------------
        
        "schema.compatibility": "NONE"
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
        print("✓ Humidity connector created successfully!")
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
