#!/bin/bash

# 1. Ejecutar Scripts de Configuración de Conectores
echo "Configurando conectores en Kafka Connect..."
python -m src.connectors.connector_temperature_to_minio
python -m src.connectors.connector_hummidity_to_minio

# Esperar unos segundos a que los conectores se asienten
sleep 5

# 2. Lanzar Productores en segundo plano
echo "Iniciando productores de sensores..."

# Temperatura (Topic: temperature-sensors)
python -m src.producers.kafka_producer_temp_1 &
python -m src.producers.kafka_producer_temp_2 &

# Humedad (Topic: humidity-sensors)
python -m src.producers.kafka_producer_hum &

echo "🚀 Todo el sistema está en marcha."