import sqlite3
from flask import Flask, jsonify, request, render_template_string
from db import get_ro_connection, init_db

app = Flask(__name__)

HTML_DASHBOARD = """<!DOCTYPE html>
<html lang="es">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Monitor Local Raspberry Pi - Tostador</title>
  <style>
    body { font-family: Arial, sans-serif; background: #121212; color: #eee; margin: 20px; }
    h1 { color: #ff9800; margin-bottom: 6px; }
    .topbar { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px; margin-bottom: 16px; }
    .banner { padding: 8px 14px; border-radius: 8px; font-size: 14px; font-weight: bold; }
    .banner-ok { background: #1b5e20; color: #a5d6a7; }
    .banner-err { background: #b71c1c; color: #ffcdd2; }
    .meta { color: #aaa; font-size: 14px; }
    .stats { display: flex; gap: 14px; margin-bottom: 18px; flex-wrap: wrap; }
    .card { background: #1e1e1e; padding: 14px 18px; border-radius: 10px; min-width: 160px; flex: 1; }
    .val { font-size: 24px; font-weight: bold; color: #00e676; margin-top: 5px; }
    .charts { display: grid; grid-template-columns: repeat(auto-fit, minmax(340px, 1fr)); gap: 16px; margin-bottom: 20px; }
    .chart-box { background: #1e1e1e; padding: 14px; border-radius: 10px; }
    .chart-box h3 { margin: 0 0 10px 0; font-size: 15px; color: #ddd; }
    canvas { width: 100%; height: 200px; background: #161616; border-radius: 6px; display: block; }
    table { width: 100%; border-collapse: collapse; background: #1e1e1e; border-radius: 8px; overflow: hidden; }
    th, td { padding: 10px; border-bottom: 1px solid #333; text-align: center; font-size: 14px; }
    th { background: #263238; color: #ff9800; }
    .ok { color: #00e676; font-weight: bold; }
    .pend { color: #ffab40; font-weight: bold; }
  </style>
</head>
<body>
  <h1>Telemetría Local - Raspberry Pi (SQLite)</h1>
  <div class="topbar">
    <div id="conn-banner" class="banner banner-ok">Conectado a Raspberry Pi (actualización cada 5 s)</div>
    <div class="meta">Última actualización: <b id="last-update">--:--:--</b></div>
  </div>

  <div class="stats">
    <div class="card"><div>Estado ESP32</div><div class="val" id="nodo-estado">--</div></div>
    <div class="card"><div>Última Temp (°C)</div><div class="val" id="ult-temp">--</div></div>
    <div class="card"><div>Última Humedad (%)</div><div class="val" id="ult-hum" style="color:#00bcd4">--</div></div>
    <div class="card"><div>Total en SQLite</div><div class="val" id="total-db">0</div></div>
    <div class="card"><div>Pendientes ThingSpeak</div><div class="val" id="pend-ts" style="color:#ffab40">0</div></div>
  </div>

  <div class="charts">
    <div class="chart-box">
      <h3>Temperatura Termocupla (°C) — Tiempo Real</h3>
      <canvas id="chart-temp" width="600" height="200"></canvas>
    </div>
    <div class="chart-box">
      <h3>Humedad Relativa DHT11 (%) — Tiempo Real</h3>
      <canvas id="chart-hum" width="600" height="200"></canvas>
    </div>
  </div>

  <table>
    <thead>
      <tr>
        <th>ID</th><th>Seq</th><th>Fecha y Hora (RTC ESP32)</th>
        <th>Temp (°C)</th><th>Humedad (%)</th><th>Sesión</th><th>Estado ThingSpeak</th>
      </tr>
    </thead>
    <tbody id="tbody-datos"></tbody>
  </table>

  <script>
    let ultimoId = 0;
    let historial = [];

    function formatTs(iso) {
      if (!iso) return 'Sin hora';
      return iso.replace('T', ' ').substring(0, 19);
    }

    function drawSeries(canvasId, points, key, color, unit) {
      const canvas = document.getElementById(canvasId);
      if (!canvas) return;
      const ctx = canvas.getContext('2d');
      const W = canvas.width, H = canvas.height;
      ctx.clearRect(0, 0, W, H);

      const valid = points.filter(p => p[key] !== null && p[key] !== undefined);
      ctx.strokeStyle = '#2c2c2c';
      ctx.lineWidth = 1;
      for (let i = 1; i <= 4; i++) {
        const y = (H - 30) * (i / 4) + 10;
        ctx.beginPath(); ctx.moveTo(48, y); ctx.lineTo(W - 12, y); ctx.stroke();
      }

      if (valid.length === 0) {
        ctx.fillStyle = '#888';
        ctx.font = '14px Arial';
        ctx.fillText('Esperando datos de sensores...', W / 2 - 90, H / 2);
        return;
      }

      let minV = Math.min(...valid.map(p => p[key]));
      let maxV = Math.max(...valid.map(p => p[key]));
      if (maxV - minV < 1.0) { minV -= 0.5; maxV += 0.5; }

      ctx.fillStyle = '#aaa';
      ctx.font = '11px Arial';
      ctx.fillText(maxV.toFixed(1) + unit, 4, 18);
      ctx.fillText(minV.toFixed(1) + unit, 4, H - 22);

      const plotW = W - 64, plotH = H - 38;
      ctx.strokeStyle = color;
      ctx.lineWidth = 2.2;
      ctx.beginPath();

      valid.forEach((p, idx) => {
        const x = 50 + (valid.length === 1 ? plotW / 2 : (idx / (valid.length - 1)) * plotW);
        const y = 12 + plotH - ((p[key] - minV) / (maxV - minV)) * plotH;
        if (idx === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      });
      ctx.stroke();

      ctx.fillStyle = color;
      valid.forEach((p, idx) => {
        const x = 50 + (valid.length === 1 ? plotW / 2 : (idx / (valid.length - 1)) * plotW);
        const y = 12 + plotH - ((p[key] - minV) / (maxV - minV)) * plotH;
        ctx.beginPath(); ctx.arc(x, y, 3.2, 0, Math.PI * 2); ctx.fill();
      });

      ctx.fillStyle = '#999';
      ctx.fillText(formatTs(valid[0].ts).substring(11), 50, H - 5);
      ctx.fillText(formatTs(valid[valid.length - 1].ts).substring(11), W - 65, H - 5);
    }

    function renderAll() {
      historial.sort((a, b) => a.ts.localeCompare(b.ts) || a.id - b.id);
      if (historial.length > 40) historial = historial.slice(historial.length - 40);

      drawSeries('chart-temp', historial, 'temp_c', '#00e676', '°');
      drawSeries('chart-hum', historial, 'hum_pct', '#00bcd4', '%');

      const tbody = document.getElementById('tbody-datos');
      tbody.innerHTML = '';
      const desc = [...historial].reverse().slice(0, 25);
      for (const r of desc) {
        const tr = document.createElement('tr');
        const badge = r.enviado_ts
          ? '<span class="ok">Sincronizado</span>'
          : '<span class="pend">En cola</span>';
        tr.innerHTML = `
          <td>${r.id}</td>
          <td>${r.seq}</td>
          <td title="${r.ts}">${formatTs(r.ts)}</td>
          <td>${r.temp_c !== null ? r.temp_c.toFixed(2) : 'null'}</td>
          <td>${r.hum_pct !== null ? r.hum_pct.toFixed(1) : 'null'}</td>
          <td>${r.sesion_id}</td>
          <td>${badge}</td>
        `;
        tbody.appendChild(tr);
      }
    }

    async function actualizarDatos() {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 4000);
      const banner = document.getElementById('conn-banner');

      try {
        const res = await fetch('/api/datos?desde_id=' + ultimoId, { signal: controller.signal });
        clearTimeout(timer);
        if (!res.ok) throw new Error('HTTP ' + res.status);
        const data = await res.json();
        if (!data.ok) throw new Error(data.error || 'Error API');

        banner.className = 'banner banner-ok';
        banner.innerText = 'Conectado a Raspberry Pi (actualización cada 5 s)';
        document.getElementById('last-update').innerText = new Date().toLocaleTimeString();

        document.getElementById('nodo-estado').innerText = data.estado_nodo;
        document.getElementById('total-db').innerText = data.total_sqlite;
        document.getElementById('pend-ts').innerText = data.pendientes_thingspeak;

        const syncedSet = new Set(data.synced_ids || []);
        historial.forEach(item => {
          if (syncedSet.has(item.id)) item.enviado_ts = 'sync';
        });

        for (const r of data.datos) {
          ultimoId = Math.max(ultimoId, r.id);
          if (r.temp_c !== null) document.getElementById('ult-temp').innerText = r.temp_c.toFixed(2) + ' °C';
          if (r.hum_pct !== null) document.getElementById('ult-hum').innerText = r.hum_pct.toFixed(1) + ' %';
          if (!historial.some(x => x.id === r.id)) {
            historial.push(r);
          }
        }
        renderAll();
      } catch (e) {
        clearTimeout(timer);
        banner.className = 'banner banner-err';
        banner.innerText = 'Sin conexión con la Raspberry Pi — reintentando cada 5 s...';
      }
    }

    setInterval(actualizarDatos, 5000);
    actualizarDatos();
  </script>
</body>
</html>"""

@app.route("/")
def index():
    return render_template_string(HTML_DASHBOARD)

@app.route("/api/datos")
def api_datos():
    try:
        desde_id = max(0, int(request.args.get("desde_id", 0)))
    except ValueError:
        return jsonify({"ok": False, "error": "desde_id debe ser entero"}), 400

    try:
        with get_ro_connection() as conn:
            if desde_id == 0:
                rows = list(reversed(conn.execute(
                    """
                    SELECT id, device_id, seq, ts, temp_c, hum_pct, sesion_id, enviado_ts
                    FROM telemetria
                    ORDER BY ts DESC, id DESC LIMIT 30
                    """
                ).fetchall()))
            else:
                rows = conn.execute(
                    """
                    SELECT id, device_id, seq, ts, temp_c, hum_pct, sesion_id, enviado_ts
                    FROM telemetria
                    WHERE id > ?
                    ORDER BY ts ASC, id ASC LIMIT 200
                    """,
                    (desde_id,),
                ).fetchall()

            synced_rows = conn.execute(
                "SELECT id FROM telemetria WHERE enviado_ts IS NOT NULL ORDER BY id DESC LIMIT 50"
            ).fetchall()
            total_sqlite = conn.execute("SELECT COUNT(*) FROM telemetria").fetchone()[0]
            pendientes_ts = conn.execute(
                "SELECT COUNT(*) FROM telemetria WHERE enviado_ts IS NULL"
            ).fetchone()[0]
            estado_row = conn.execute(
                "SELECT estado FROM estado_nodo WHERE device_id = 'tostador01'"
            ).fetchone()

        return jsonify({
            "ok": True,
            "estado_nodo": estado_row["estado"] if estado_row else "desconocido",
            "total_sqlite": total_sqlite,
            "pendientes_thingspeak": pendientes_ts,
            "synced_ids": [r["id"] for r in synced_rows],
            "datos": [dict(r) for r in rows],
        })
    except sqlite3.Error as e:
        return jsonify({
            "ok": False,
            "error": f"Base de datos no disponible temporalmente: {e}",
            "datos": [],
        }), 503

if __name__ == "__main__":
    init_db()
    app.run(host="0.0.0.0", port=5000)