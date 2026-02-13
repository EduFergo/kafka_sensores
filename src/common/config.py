# Configuración general de Kafka
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
MESSAGES_PER_SECOND = 1

# Definición de Temas (Topics)
TOPIC_TEMP = 'temperature-readings'
TOPIC_HUM = 'humidity-sensors'

# Catálogo de sensores
SENSORES_DATA = {
    1: {"location": "Madrid", "base": 20.0, "topic": TOPIC_TEMP},
    2: {"location": "Barcelona", "base": 19.0, "topic": TOPIC_TEMP},
    3: {"location": "Sevilla", "base": 50.0, "topic": TOPIC_HUM},
}