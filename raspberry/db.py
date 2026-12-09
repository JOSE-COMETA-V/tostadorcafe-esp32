import os
import sqlite3

DB_PATH = os.path.expanduser(os.getenv("DB_PATH", "/home/jjd/tostador_rpi/tostador.db"))

def get_connection():
    conn = sqlite3.connect(DB_PATH, timeout=10.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=FULL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn

def get_ro_connection():
    uri = f"file:{DB_PATH}?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=3000;")
    return conn

def check_integrity():
    with get_connection() as conn:
        res = conn.execute("PRAGMA integrity_check;").fetchone()[0]
        if res != "ok":
            raise RuntimeError(f"Error de integridad en SQLite: {res}")
    return True

def init_db():
    with get_connection() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS telemetria (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                device_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                ts TEXT NOT NULL,
                temp_c REAL,
                hum_pct REAL,
                sesion_id INTEGER DEFAULT 0,
                recibido_ts TEXT NOT NULL,
                enviado_ts TEXT DEFAULT NULL,
                ts_entry_id INTEGER DEFAULT NULL,
                UNIQUE(device_id, seq)
            );
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS estado_nodo (
                device_id TEXT PRIMARY KEY,
                estado TEXT NOT NULL,
                actualizado_ts TEXT NOT NULL
            );
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_telemetria_pendientes
            ON telemetria (enviado_ts, id);
        """)
        conn.commit()

if _name_ == "_main_":
    init_db()
    check_integrity()
    print(f"SQLite OK (WAL + synchronous=FULL + integrity_check=ok) en: {DB_PATH}")