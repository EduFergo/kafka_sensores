"""
Funciones auxiliares para generar timestamps falseados
Cada segundo real = 1 hora simulada
"""

from datetime import datetime, timedelta

# Fecha base simulada
BASE_TIMESTAMP = datetime(2025, 2, 13, 0, 0, 0)

def timestamp_simulado(hora_simulada: int) -> str:
    """
    Genera un timestamp falseado a partir de la hora simulada
    hora_simulada: cada unidad = 1 hora
    Devuelve string en formato 'YYYY-MM-DD HH:MM:SS'
    """
    ts = BASE_TIMESTAMP + timedelta(hours=hora_simulada)
    return ts.strftime("%Y-%m-%d %H:%M:%S")
