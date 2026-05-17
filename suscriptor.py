import json
import sqlite3
from datetime import datetime
import paho.mqtt.client as mqtt

# ── Configuración ──────────────────────────────────────────
BROKER = "localhost"
PUERTO = 1883
DB     = "telemetria.db"

# ── Crear tablas en SQLite ─────────────────────────────────
def inicializar_base_datos():
    con = sqlite3.connect(DB)
    cur = con.cursor()
    cur.execute("""CREATE TABLE IF NOT EXISTS gps_data (
        id         INTEGER PRIMARY KEY AUTOINCREMENT,
        vehicle_id TEXT, lat REAL, lng REAL, speed REAL, timestamp TEXT)""")
    cur.execute("""CREATE TABLE IF NOT EXISTS temp_data (
        id         INTEGER PRIMARY KEY AUTOINCREMENT,
        vehicle_id TEXT, temperature REAL, unit TEXT, timestamp TEXT)""")
    cur.execute("""CREATE TABLE IF NOT EXISTS fuel_data (
        id         INTEGER PRIMARY KEY AUTOINCREMENT,
        vehicle_id TEXT, fuel_level REAL, unit TEXT, timestamp TEXT)""")
    con.commit()
    con.close()
    print("Base de datos inicializada.")

# ── Callback: llega un mensaje ─────────────────────────────
def al_recibir_mensaje(cliente, userdata, mensaje):
    topic   = mensaje.topic
    payload = json.loads(mensaje.payload.decode())
    con     = sqlite3.connect(DB)
    cur     = con.cursor()

    if "/gps" in topic:
        cur.execute(
            "INSERT INTO gps_data (vehicle_id, lat, lng, speed, timestamp) VALUES (?,?,?,?,?)",
            (payload["vehicle_id"], payload["lat"], payload["lng"], payload["speed"], payload["timestamp"])
        )

    elif "/temperatura" in topic:
        if payload["temperature"] > 4:
            print(f"ALERTA: {payload['vehicle_id']} temperatura alta → {payload['temperature']}°C")
        cur.execute(
            "INSERT INTO temp_data (vehicle_id, temperature, unit, timestamp) VALUES (?,?,?,?)",
            (payload["vehicle_id"], payload["temperature"], payload["unit"], payload["timestamp"])
        )

    elif "/combustible" in topic:
        if payload["fuel_level"] < 20:
            print(f"ALERTA: {payload['vehicle_id']} combustible bajo → {payload['fuel_level']}%")
        cur.execute(
            "INSERT INTO fuel_data (vehicle_id, fuel_level, unit, timestamp) VALUES (?,?,?,?)",
            (payload["vehicle_id"], payload["fuel_level"], payload["unit"], payload["timestamp"])
        )

    con.commit()
    con.close()

# ── Programa principal ─────────────────────────────────────
def principal():
    inicializar_base_datos()
    cliente = mqtt.Client()
    cliente.on_message = al_recibir_mensaje
    cliente.connect(BROKER, PUERTO)
    cliente.subscribe("flota/+/gps")
    cliente.subscribe("flota/+/temperatura")
    cliente.subscribe("flota/+/combustible")
    print("Suscriptor activo. Escuchando topics flota/+/...")
    cliente.loop_forever()

if __name__ == "__main__":
    principal()