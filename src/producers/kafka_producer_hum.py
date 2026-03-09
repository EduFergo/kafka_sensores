import time
import random
from src.common.config import KAFKA_BOOTSTRAP_SERVERS, SENSORES_DATA
from src.common.common_producer import get_kafka_producer, enviar_mensaje
from src.common.utils_timestamp import timestamp_simulado

def main():
    prod = get_kafka_producer(KAFKA_BOOTSTRAP_SERVERS)
    id_s = 3
    conf = SENSORES_DATA[id_s]
    
    print(f"💧 Iniciado Sensor {id_s} - HUMEDAD (Ciclo Nocturno)")
    hora = 0
    try:
        while True:
            hora += 1
            dia = hora // 24
            h_dia = hora % 24
            
            # Lógica: +10% si es de noche (18h a 06h)
            inc = 10.0 if (h_dia >= 18 or h_dia < 6) else 0.0
            hum = round(conf["base"] + inc + random.uniform(-2.0, 2.0), 2)
            
            lectura = {
                "sensor_id": id_s, 
                "humidity": hum, 
                "location": conf["location"],
                "timestamp": timestamp_simulado(hora)
            }
            
            if enviar_mensaje(prod, conf["topic"], lectura):
                print(f"✅ S{id_s}   |   {hum}%    |   Día: {dia}   |   Hora : {h_dia:02d}:00")
            time.sleep(0.5)
    except KeyboardInterrupt:
        prod.close()

if __name__ == "__main__": main()