import json
import pika
import paho.mqtt.client as mqtt

# ── Configuración ──────────────────────────────────────────
MQTT_BROKER   = "localhost"
MQTT_PORT     = 1883
RABBITMQ_HOST = "localhost"
RABBITMQ_USER = "admin"
RABBITMQ_PASS = "admin123"

# ── Conectar a RabbitMQ y declarar colas ───────────────────
def configurar_rabbitmq():
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    parameters  = pika.ConnectionParameters(
        host=RABBITMQ_HOST, port=5672, credentials=credentials
    )
    conexion = pika.BlockingConnection(parameters)
    canal    = conexion.channel()
    canal.queue_declare(queue="cola.gps.telemetria",      durable=True)
    canal.queue_declare(queue="cola.alertas.temperatura", durable=True)
    canal.queue_declare(queue="cola.combustible.nivel",   durable=True)
    print("[BRIDGE] Colas RabbitMQ creadas exitosamente")
    return conexion, canal

# ── Callback: llega un mensaje MQTT ───────────────────────
def al_recibir_mensaje_mqtt(cliente, datos_usuario, mensaje):
    topic = mensaje.topic
    canal = datos_usuario["rabbitmq_channel"]
    try:
        payload = json.loads(mensaje.payload.decode())
    except Exception:
        return

    props = pika.BasicProperties(delivery_mode=2)

    if "/gps" in topic:
        canal.basic_publish(exchange="", routing_key="cola.gps.telemetria",
                            body=json.dumps(payload), properties=props)
        print(f"[BRIDGE] GPS → RabbitMQ: {payload.get('vehicle_id')}")

    elif "/temperatura" in topic:
        if payload.get("temperature", 0) > 4:
            alerta = {"type": "TEMP_ALERT", "message": "Temperatura excedida", **payload}
            canal.basic_publish(exchange="", routing_key="cola.alertas.temperatura",
                                body=json.dumps(alerta), properties=props)
            print(f"[BRIDGE] ALERTA TEMP: {payload.get('vehicle_id')} → {payload.get('temperature')}°C")

    elif "/combustible" in topic:
        if payload.get("fuel_level", 100) < 20:
            alerta = {"type": "FUEL_LOW", "message": "Combustible bajo", **payload}
            canal.basic_publish(exchange="", routing_key="cola.combustible.nivel",
                                body=json.dumps(alerta), properties=props)
            print(f"[BRIDGE] ALERTA FUEL: {payload.get('vehicle_id')} → {payload.get('fuel_level')}%")

# ── Programa principal ─────────────────────────────────────
def principal():
    conexion_rabbit, canal_rabbit = configurar_rabbitmq()
    cliente = mqtt.Client(userdata={"rabbitmq_channel": canal_rabbit})
    cliente.on_message = al_recibir_mensaje_mqtt
    cliente.connect(MQTT_BROKER, MQTT_PORT)
    cliente.subscribe("flota/#")
    print("[BRIDGE] Escuchando flota/#... (Ctrl+C para detener)")
    try:
        cliente.loop_forever()
    except KeyboardInterrupt:
        print("\n[BRIDGE] Deteniendo...")
        cliente.disconnect()
        conexion_rabbit.close()

if __name__ == "__main__":
    principal()