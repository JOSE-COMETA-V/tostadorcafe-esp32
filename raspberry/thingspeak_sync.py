import os
import time
from datetime import datetime, timezone
import requests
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
CHANNEL_ID = os.getenv("THINGSPEAK_CHANNEL_ID", "")
WRITE_API_KEY = os.getenv("THINGSPEAK_WRITE_API_KEY", "")

URL_SINGLE = "https://api.thingspeak.com/update.json"
URL_BULK = f"https://api.thingspeak.com/channels/{CHANNEL_ID}/bulk_update.json"

BASE_INTERVAL_S = 16.0
MAX_BACKOFF_S = 120.0
MAX_BULK_BATCH = 960  # Límite oficial por petición bulk en ThingSpeak

def enviar_individual(row):
    payload = {"api_key": WRITE_API_KEY, "created_at": row["ts"]}
    if row["temp_c"] is not None:
        payload["field1"] = row["temp_c"]
    if row["hum_pct"] is not None:
        payload["field2"] = row["hum_pct"]
    payload["field3"] = row["seq"]
    payload["field4"] = row["sesion_id"]

    try:
        resp = requests.post(URL_SINGLE, json=payload, timeout=10)
        if resp.status_code in (200, 202):
            body = resp.json()
            entry_id = int(body.get("entry_id", 0)) if isinstance(body, dict) else 0
            if entry_id > 0:
                now_iso = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")
                with get_connection() as conn:
                    conn.execute(
                        "UPDATE telemetria SET enviado_ts = ?, ts_entry_id = ? WHERE id = ? AND enviado_ts IS NULL",
                        (now_iso, entry_id, row["id"]),
                    )
                    conn.commit()
                print(f"[ThingSpeak] Subido id={row['id']} seq={row['seq']} -> entry_id={entry_id}")
                return "OK"
            print(f"[ThingSpeak] Rechazado por ventana de tiempo (respuesta: {resp.text})")
            return "RATE_LIMIT"
        elif resp.status_code == 401:
            print("[ThingSpeak] ERROR 401: Write API Key inválida en .env")
            return "AUTH_ERR"
        elif resp.status_code == 429:
            print("[ThingSpeak] HTTP 429: Rate limit alcanzado, aplicando backoff...")
            return "RATE_LIMIT"
        else:
            print(f"[ThingSpeak] HTTP {resp.status_code}: {resp.text}")
            return "RETRY"
    except requests.exceptions.RequestException as e:
        print(f"[ThingSpeak] Sin Internet (queda en cola SQLite): {e}")
        return "NET_ERR"

def enviar_lote_recuperacion(rows):
    updates = []
    for r in rows:
        item = {"created_at": r["ts"]}
        if r["temp_c"] is not None:
            item["field1"] = r["temp_c"]
        if r["hum_pct"] is not None:
            item["field2"] = r["hum_pct"]
        item["field3"] = r["seq"]
        item["field4"] = r["sesion_id"]
        updates.append(item)

    payload = {"write_api_key": WRITE_API_KEY, "updates": updates}
    try:
        resp = requests.post(URL_BULK, json=payload, timeout=15)
        if resp.status_code in (200, 202):
            now_iso = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")
            ids = [(now_iso, r["id"]) for r in rows]
            with get_connection() as conn:
                conn.executemany(
                    "UPDATE telemetria SET enviado_ts = ?, ts_entry_id = -1 WHERE id = ? AND enviado_ts IS NULL",
                    ids,
                )
                conn.commit()
            print(f"[ThingSpeak BULK] Subidos {len(rows)} registros (seq {rows[0]['seq']}..{rows[-1]['seq']})")
            return "OK"
        elif resp.status_code == 401:
            print("[ThingSpeak BULK] ERROR 401: Revisa CHANNEL_ID y WRITE_API_KEY en .env")
            return "AUTH_ERR"
        elif resp.status_code == 429:
            print("[ThingSpeak BULK] HTTP 429: Rate limit en lote, aplicando backoff...")
            return "RATE_LIMIT"
        else:
            print(f"[ThingSpeak BULK] HTTP {resp.status_code}: {resp.text}")
            return "RETRY"
    except requests.exceptions.RequestException as e:
        print(f"[ThingSpeak BULK] Sin Internet ({len(rows)} pendientes en cola): {e}")
        return "NET_ERR"

def main():
    if not WRITE_API_KEY or not CHANNEL_ID:
        raise RuntimeError("Falta configurar THINGSPEAK_CHANNEL_ID y THINGSPEAK_WRITE_API_KEY en .env")
    init_db()
    wait_s = BASE_INTERVAL_S
    last_attempt_t = 0.0

    while True:
        elapsed = time.monotonic() - last_attempt_t
        if elapsed < wait_s:
            time.sleep(wait_s - elapsed)

        with get_connection() as conn:
            pendientes = conn.execute(
                """
                SELECT id, seq, ts, temp_c, hum_pct, sesion_id
                FROM telemetria
                WHERE enviado_ts IS NULL
                ORDER BY ts ASC, id ASC
                LIMIT ?
                """,
                (MAX_BULK_BATCH,),
            ).fetchall()

        if not pendientes:
            wait_s = BASE_INTERVAL_S
            time.sleep(2.0)
            continue

        last_attempt_t = time.monotonic()
        if len(pendientes) == 1:
            status = enviar_individual(pendientes[0])
        else:
            status = enviar_lote_recuperacion(pendientes)

        if status == "OK":
            wait_s = BASE_INTERVAL_S
        elif status in ("RATE_LIMIT", "NET_ERR", "RETRY"):
            wait_s = min(MAX_BACKOFF_S, wait_s * 2.0)
            print(f"[Backoff] Próximo intento en {wait_s:.0f} s")
        else:
            wait_s = 60.0

if __name__ == "__main__":
    main()