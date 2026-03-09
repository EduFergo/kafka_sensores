import time
import random
from src.common.config import KAFKA_BOOTSTRAP_SERVERS, SENSORES_DATA
from src.common.common_producer import get_kafka_producer, enviar_mensaje
from src.common.utils_timestamp import timestamp_simulado

def main():
    prod = get_kafka_producer(KAFKA_BOOTSTRAP_SERVERS)
    id_s = 2
    conf = SENSORES_DATA[id_s]
    
    print(f"🟢 Iniciado Sensor {id_s} - ESTABLE")
    hora = 0
    try:
        while True:
            hora += 1
            dia = hora // 24
            h_dia = hora % 24

            # Lógica: Base + solo ruido (sin tendencia)
            temp = round(conf["base"] + random.uniform(-0.4, 0.4), 2)
            
            lectura = {
                "sensor_id": id_s, 
                "temperature": temp, 
                "location": conf["location"],
                "timestamp": timestamp_simulado(hora)
            }
            
            if enviar_mensaje(prod, conf["topic"], lectura):
                 print(f"✅ S{id_s}   |   {temp}°C   |   Día: {dia}   |   Hora: {h_dia}:00")
            time.sleep(0.5)
    except KeyboardInterrupt:
        prod.close()

if __name__ == "__main__": main()