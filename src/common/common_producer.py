import json
from kafka import KafkaProducer

def get_kafka_producer(servers):
    return KafkaProducer(
        bootstrap_servers=servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',
        retries=3
    )

def enviar_mensaje(producer, topic, datos):
    """Encapsula el envío síncrono y la gestión de errores"""
    try:
        future = producer.send(topic, value=datos)
        future.get(timeout=10)
        return True
    except Exception as e:
        print(f"❌ Error en Kafka: {e}")
        return False