# Sistema IoT Distribuido para Control y Telemetría de Tostador de Café

Sistema IoT de arquitectura distribuida para el control térmico, monitoreo ambiental y registro histórico de un tostador de café (*Coffea arabica*, lote calibrado de 100 g). El nodo de campo está implementado sobre **ESP32 (ESP-IDF)** con respaldo local en **MicroSD**, reloj en tiempo real (**RTC DS3231**) y servidor web embebido, mientras que el procesamiento Edge corre en una **Raspberry Pi** mediante **MQTT (Mosquitto)**, **SQLite (Modo WAL)**, servidor web local (**Flask**) y sincronización en la nube con **ThingSpeak**.

---

## 1. Arquitectura del Sistema

    [Sensores: MAX6675 + DHT11 + RTC DS3231]
                      │
                      ▼
         ┌─────────────────────────┐       HTTP :80 (LAN)       ┌──────────────────────────┐
         │   ESP32 (ESP-IDF V3)    │◄──────────────────────────►│ Navegador Web Operador   │
         │ - Control SSR (Motor y  │                            └──────────────────────────┘
         │   Pistola de Calor)     │
         │ - Respaldo MicroSD CSV  │
         │ - Backfill automático   │
         └────────────┬────────────┘
                      │ Wi-Fi / MQTT QoS 1 (Puerto 1883)
                      ▼
    ┌───────────────────────────────────────────────────┐
    │            RASPBERRY PI (Servidor Edge)           │
    │                                                   │
    │  [Broker Mosquitto :1883]                         │
    │             │                                     │
    │             ▼                                     │
    │  [Script Suscriptor (mqtt_ingestor.py)]           │
    │             │ INSERT OR IGNORE                    │
    │             ▼                                     │
    │  [Base de Datos SQLite (Modo WAL)]                │
    │        │                        │                 │
    │        ▼ SELECT                 ▼ Cola Outbox     │
    │  [Servidor Web Flask :5000]  [Sincronizador TS]   │
    └────────┬────────────────────────┬─────────────────┘
             │ HTTP :5000 (LAN)       │ HTTPS :443 (API REST)
             ▼                        ▼
    ┌─────────────────────┐  ┌──────────────────────────┐
    │ Navegador Web LAN   │  │    ThingSpeak Cloud      │
    └─────────────────────┘  └──────────────────────────┘

### Flujo de Datos y Tolerancia a Fallos

1. **Adquisición y Control Local (ESP32):** Cada segundo lee la termocupla tipo K (**MAX6675**) y el sensor de humedad (**DHT11**). Ejecuta el control de temperatura por histéresis (+/- 5 °C) sobre la pistola de calor y el control por pulsos del motor del tambor mediante relés de estado sólido (SSR), tanto en modo **Manual** como **Automático**.
2. **Estampa de Tiempo y Persistencia en Borde:** Cada 5 segundos genera una trama con identificador de secuencia monotónico (`seq` persistido en NVS) y marca de tiempo ISO 8601 (`-05:00`) tomada directamente del **RTC DS3231** (sincronizado vía SNTP cuando hay internet). Todas las sesiones (`sesion.csv`) y muestras (`telem.csv`) se guardan en la tarjeta **MicroSD**.
3. **Transporte MQTT y Recuperación Offline (*Backfill*):** Publica en el tópico `tostador/tostador01/telemetria` con **QoS 1** y espera confirmación `PUBACK` del broker antes de actualizar el puntero `sync_seq` en NVS. Ante caídas de Wi-Fi o del broker, el nodo sigue operando y guardando en la SD; al reconectar, reenvía automáticamente en lotes (`BACKFILL_BATCH_SIZE = 8`) los registros pendientes sin pérdida ni duplicación.
4. **Servidor Edge (Raspberry Pi):**
   * **Broker Mosquitto (Puerto 1883):** Recibe telemetría y el estado de conexión (`tostador/tostador01/estado` con *Last Will and Testament*).
   * **Suscriptor Python (`mqtt_ingestor.py`) + SQLite (Modo WAL):** Inserta los registros mediante `INSERT OR IGNORE` con restricción `UNIQUE(device_id, seq)` para garantizar idempotencia.
   * **Servidor Web Local (`web_server.py`, Puerto 5000):** Expone una API REST (`GET /api/datos?desde_id=N`) y un panel web en la red local con actualización dinámica mediante `fetch`.
   * **Sincronizador Cloud (`thingspeak_sync.py`):** Lee los registros pendientes de SQLite (`enviado_ts = 0`), los envía a ThingSpeak conservando su marca de tiempo original (`created_at`) y los marca como sincronizados solo tras recibir confirmación HTTP válida.

---

## 2. Estructura del Repositorio

    tostadorcafe-esp32/
    ├── docs/
    │   ├── CodigoProyecto/
    │   │   ├── Linda/                 # Versión 1: base del firmware ESP-IDF
    │   │   ├── LindaV2/               # Versión 2: integración de sensores, RTC, SD y web local
    │   │   └── LindaV3/               # Versión 3 (Final): MQTT QoS 1, PUBACK y backfill desde SD
    │   ├── InformeProyecto/           # Documento técnico e informe final del proyecto
    │   ├── bom/                       # Lista de materiales (Bill of Materials)
    │   ├── datasheets/                # Hojas de datos (ESP32, MAX6675, DS3231, DHT11, SSR)
    │   ├── documentacion-doxygen/     # Documentación técnica del código fuente
    │   └── schematics/                # Esquemático eléctrico y diagrama de arquitectura (V2.0)
    ├── raspberry/                     # Scripts del servidor Edge (mqtt_ingestor.py, web_server.py, thingspeak_sync.py)
    └── README.md                      # Documentación general, pinout y guía de arranque

---

## 3. Mapa de Conexiones de Hardware (ESP32)

| Componente | Interfaz / Bus | Pines ESP32 | Descripción / Notas Técnicas |
| :--- | :--- | :--- | :--- |
| **Termocupla Tipo K (MAX6675)** | SPI (`SPI3_HOST`) | `MISO (SO): GPIO 27`, `CLK (SCK): GPIO 14`, `CS: GPIO 4` | Lectura de temperatura del tambor (30 °C - 250 °C) |
| **Sensor DHT11** | Digital 1-Wire | `DATA: GPIO 32` | Humedad relativa inicial del grano (con pull-up 4.7 kΩ a 3.3V) |
| **Reloj Tiempo Real (DS3231)** | I2C (`I2C_NUM_0`) | `SDA: GPIO 21`, `SCL: GPIO 22` | Reloj respaldado por batería CR2032 (`0x68`) |
| **Módulo MicroSD** | SPI (`SPI2_HOST`) | `MOSI: GPIO 23`, `MISO: GPIO 19`, `CLK: GPIO 18`, `CS: GPIO 5` | Almacenamiento FATFS (`/sdcard/sesion.csv` y `/sdcard/telem.csv`) |
| **SSR Motor Tambor** | Salida Digital DC | `GPIO 26` | Control por pulsos (100 ms ON / 600 ms periodo) para motor AC 110V |
| **SSR Pistola de Calor** | Salida Digital DC | `GPIO 25` | Control térmico por histéresis para resistencia calefactora AC 110V |
| **Buzzer Activo** | Salida Digital | `GPIO 33` | Señal acústica intermitente durante el proceso de tostado |
| **LED Proceso Activo** | Salida Digital | `GPIO 17 (TX2)` | Indicador visual verde con resistencia limitadora de 220 Ω |
| **LED Proceso Detenido** | Salida Digital | `GPIO 16 (RX2)` | Indicador visual rojo con resistencia limitadora de 220 Ω |

---

## 4. Esquema de Trama MQTT

* **Tópico de telemetría:** `tostador/tostador01/telemetria` (QoS 1)
* **Tópico de estado:** `tostador/tostador01/estado` (QoS 1, *retained*: `"online"` / `"offline"`)
* **Periodo de muestreo:** `5 segundos`

Trama JSON publicada:

    {
      "v": 1,
      "device_id": "tostador01",
      "seq": 105,
      "ts": "2026-12-09T14:20:05-05:00",
      "temp_c": 64.75,
      "hum_pct": 58.0,
      "sesion_id": 3
    }

---

## 5. Procedimiento de Arranque Manual

### Paso 1: Verificar Broker MQTT y Entorno Virtual en la Raspberry Pi

1. Verificar que el servicio **Mosquitto** esté activo y escuchando en el puerto `1883`:

        sudo systemctl start mosquitto
        sudo systemctl status mosquitto

2. Activar el entorno virtual de Python en la Raspberry Pi:

        source ~/sensor280_env/bin/activate

### Paso 2: Iniciar Servicios Edge en la Raspberry Pi

Con el entorno virtual activado (`(sensor280_env)`), ejecutar los tres procesos principales en orden (los dos primeros en segundo plano con `&` y el servidor web en primer plano):

    python3 mqtt_ingestor.py &
    python3 thingspeak_sync.py &
    python3 web_server.py

*Para monitorear en vivo desde otra terminal las tramas MQTT que llegan desde el ESP32:*

    mosquitto_sub -h localhost -t "tostador/#" -v

### Paso 3: Encender el Nodo ESP32 y Verificar Operación

1. Insertar la tarjeta **MicroSD** formateada en FAT32 y energizar el sistema **ESP32** junto con la etapa de potencia AC (110V).
2. Verificar por puerto serial (`115200 baudios`) la secuencia de arranque:
   * Inicialización del **RTC DS3231** con hora válida (`RTC OK`).
   * Montaje del sistema de archivos en la SD (`SD lista`).
   * Conexión a la red Wi-Fi y publicación de `"online"` en el broker MQTT (`192.168.0.30:1883`).
3. Acceder a las interfaces de operación y monitoreo desde cualquier navegador en la red local:
   * **Panel de Control del Tostador (ESP32):** `http://<IP_ESP32>/`
   * **Dashboard Histórico Local (Raspberry Pi):** `http://192.168.0.30:5000/`
   * **Canal Remoto en la Nube:** ThingSpeak Cloud
