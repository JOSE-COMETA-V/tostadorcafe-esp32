import json
import os
from datetime import datetime, timezone
import paho.mqtt.client as mqtt
from db import get_connection, init_db

def load_env():
    env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if os.path.exists(env_path):
        with open(env_path) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    os.environ.setdefault(k.strip(), v.strip())

load_env()
MQTT_BROKER = os.getenv("MQTT_BROKER", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))

def on_connect(client, userdata, flags, reason_code, properties=None):
    print(f"[MQTT] Conectado a {MQTT_BROKER}:{MQTT_PORT} (rc={reason_code}, sesion_persistente=True)")
    client.subscribe("tostador/+/telemetria", qos=1)
    client.subscribe("tostador/+/estado", qos=1)

def on_message(client, userdata, msg):
    topic = msg.topic
    payload_str = msg.payload.decode("utf-8", errors="replace").strip()
    now_iso = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")

    try:
        parts = topic.split("/")
        if len(parts) != 3:
            return
        device_id, tipo = parts[1], parts[2]

        if tipo == "estado":
            with get_connection() as conn:
                conn.execute(
                    """
                    INSERT INTO estado_nodo (device_id, estado, actualizado_ts)
                    VALUES (?, ?, ?)
                    ON CONFLICT(device_id) DO UPDATE SET
                        estado = excluded.estado,
                        actualizado_ts = excluded.actualizado_ts
                    """,
                    (device_id, payload_str, now_iso),
                )
                conn.commit()
            print(f"[ESTADO] {device_id} -> {payload_str}")

        elif tipo == "telemetria":
            data = json.loads(payload_str)
            dev = data.get("device_id", device_id)
            seq = int(data["seq"])
            ts = data.get("ts")

            # Regla R2: Nunca inventar timestamp con el reloj de la RPi si el RTC del ESP32 no era válido
            if not ts or not isinstance(ts, str) or len(ts) < 19:
                print(f"[AVISO RTC] Muestra seq={seq} descartada por llegar sin timestamp válido del ESP32")
                return

            temp_c = data.get("temp_c")
            hum_pct = data.get("hum_pct")
            sesion_id = int(data.get("sesion_id", 0))

            with get_connection() as conn:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO telemetria
                        (device_id, seq, ts, temp_c, hum_pct, sesion_id, recibido_ts)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (dev, seq, ts, temp_c, hum_pct, sesion_id, now_iso),
                )
                conn.commit()
                if cur.rowcount > 0:
                    print(f"[SQLite] Guardado seq={seq} ts={ts} temp={temp_c} hum={hum_pct}")
                else:
                    print(f"[SQLite] Duplicado ignorado seq={seq}")
    except Exception as e:
        print(f"[ERROR MQTT] Tópico={topic} payload={payload_str}: {e}")

def main():
    init_db()
    # Sesión persistente (clean_session=False) para que Mosquitto retenga QoS 1 si el script se reinicia
    try:
        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id="rpi_ingestor",
            clean_session=False,
        )
    except AttributeError:
        client = mqtt.Client(client_id="rpi_ingestor", clean_session=False)

    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
    client.loop_forever()

if __name__ == "__main__":
    main()