import json
import time
import random
from datetime import datetime
import paho.mqtt.client as mqtt

# ── Configuración ──────────────────────────────────────────
BROKER    = "localhost"
PUERTO    = 1883
VEHICULOS = ["VH-001", "VH-002", "VH-003"]

# ── Callback de conexión ───────────────────────────────────
def on_connect(cliente, userdata, flags, rc):
    print(f"[{datetime.now()}] Conectado al broker MQTT (rc={rc})")

# ── Funciones de simulación ────────────────────────────────
def simular_gps(vehicle_id):
    base_lat = -2.1709
    base_lng = -79.9224
    return {
        "lat"  : round(base_lat + random.uniform(-0.01, 0.01), 6),
        "lng"  : round(base_lng + random.uniform(-0.01, 0.01), 6),
        "speed": round(random.uniform(20, 80), 1)
    }

def simular_temperatura(vehicle_id):
    return {
        "temperature": round(random.uniform(-5, 8), 1),
        "unit"       : "celsius"
    }

def simular_combustible(vehicle_id):
    return {
        "fuel_level": round(random.uniform(10, 100), 1),
        "unit"      : "percent"
    }

# ── Programa principal ─────────────────────────────────────
def principal():
    cliente = mqtt.Client()
    cliente.on_connect = on_connect
    cliente.connect(BROKER, PUERTO)
    cliente.loop_start()

    print("Iniciando simulador de sensores IoT...")

    try:
        while True:
            for vehiculo in VEHICULOS:
                timestamp = datetime.now().isoformat()

                # GPS
                datos_gps = {"vehicle_id": vehiculo, "timestamp": timestamp, **simular_gps(vehiculo)}
                cliente.publish(f"flota/{vehiculo}/gps", json.dumps(datos_gps))

                # Temperatura
                datos_temp = {"vehicle_id": vehiculo, "timestamp": timestamp, **simular_temperatura(vehiculo)}
                cliente.publish(f"flota/{vehiculo}/temperatura", json.dumps(datos_temp))

                # Combustible
                datos_fuel = {"vehicle_id": vehiculo, "timestamp": timestamp, **simular_combustible(vehiculo)}
                cliente.publish(f"flota/{vehiculo}/combustible", json.dumps(datos_fuel))

                print(f"[{timestamp}] Datos publicados para {vehiculo}")

            time.sleep(5)

    except KeyboardInterrupt:
        print("Deteniendo simulador...")
        cliente.loop_stop()
        cliente.disconnect()

if __name__ == "__main__":
    principal()