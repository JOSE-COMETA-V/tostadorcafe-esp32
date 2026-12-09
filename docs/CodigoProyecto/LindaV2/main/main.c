#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <time.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <dirent.h>

#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"
#include "freertos/queue.h"

#include "driver/spi_master.h"
#include "driver/gpio.h"
#include "driver/i2c.h"
#include "driver/sdspi_host.h"

#include "esp_log.h"
#include "esp_wifi.h"
#include "esp_event.h"
#include "nvs_flash.h"
#include "nvs.h"
#include "esp_netif.h"
#include "esp_sntp.h"
#include "esp_http_server.h"
#include "esp_vfs_fat.h"
#include "sdmmc_cmd.h"
#include "esp_timer.h"
#include "rom/ets_sys.h"

#include "mqtt_client.h"          // Cliente MQTT (componente "mqtt" de ESP-IDF)

static const char *TAG = "THERMO_RTC_SD_WEB";

// --- Configuración Wi-Fi Station ---
#define WIFI_SSID      "RANR"
#define WIFI_PASS      "Colombia1989@"

// =======================================================================
// IDENTIDAD DEL NODO, TÓPICOS Y ESQUEMA DE LA TRAMA MQTT
// =======================================================================
// Tópicos jerárquicos: proyecto/nodo/tipo
//   tostador/tostador01/telemetria  -> JSON de cada muestra (QoS 1)
//   tostador/tostador01/estado      -> "online" / "offline" (retenido, LWT)
//
// Esquema del payload de telemetría (versión 1, <= 128 bytes):
//   {"v":1,"device_id":"tostador01","seq":128,"ts":"2026-12-02T16:20:31-05:00","temp_c":27.75,"hum_pct":58.0}
//
//   v          int     versión del esquema
//   device_id  string  identificador del nodo
//   seq        uint32  número de muestra, monotónico (continúa tras reinicios)
//   ts         string  ISO 8601 con zona (hora de Colombia, -05:00), tomado en el instante de la
//                      muestra (null = hora no válida)
//   temp_c     float   temperatura de la termocupla en °C   (null si el sensor falló)
//   hum_pct    float   humedad relativa del DHT11 en %      (null si el sensor falló)
//
// QoS 1: cada muestra debe llegar al menos una vez (la RPi descarta duplicados con
// UNIQUE(device_id, seq)). QoS 0 perdería muestras ante cualquier microcorte de Wi-Fi.
#define DEVICE_ID              "tostador01"
#define PAYLOAD_VERSION        1

#define MQTT_BROKER_URL        "mqtt://192.168.0.102:1883"
#define MQTT_CLIENT_ID         DEVICE_ID
// Si en Mosquitto se configuró usuario y contraseña (allow_anonymous false), ponerlos aquí
#define MQTT_USERNAME          NULL
#define MQTT_PASSWORD          NULL

#define MQTT_TOPIC_TELEMETRY   "tostador/" DEVICE_ID "/telemetria"
#define MQTT_TOPIC_STATUS      "tostador/" DEVICE_ID "/estado"
#define MQTT_QOS_TELEMETRY     1
#define MQTT_KEEPALIVE_S       30

// Periodo de muestreo (s): cada muestra recibe un seq y un ts, y va a MQTT, SD y puerto serie
#define TELEMETRY_PERIOD_S     5

// =======================================================================
// POLÍTICA DE TIEMPO
// =======================================================================
// Formato único en SD, MQTT y SQLite: ISO 8601 con zona, p. ej. 2026-12-02T16:20:31-05:00.
// Internamente la hora se maneja como epoch UTC y solo se convierte a texto al escribir/publicar.
// El RTC DS3231 guarda la hora LOCAL de Colombia (UTC-5, sin horario de verano);
// con TZ=COT5 las funciones mktime()/localtime_r() hacen la conversión.
#define TZ_ISO_SUFFIX          "-05:00"
// Con red, SNTP corrige el RTC; sin red, el RTC es la fuente de respaldo.
#define TIMEZONE_POSIX         "COT5"
#define NTP_SERVER             "pool.ntp.org"     // Si no hay internet, usar la IP de la RPi (con NTP activo)
#define EPOCH_MIN_VALID        1735689600LL       // 2025-01-01 UTC: una hora anterior se considera no válida
#define I2C_TIMEOUT_MS         200

// --- Configuración de Pines ---
// Relé del MOTOR del barril/tambor de la tostadora
#define MOTOR_RELAY_PIN   GPIO_NUM_26
// Relé de la FUENTE DE CALOR (calefactor)
#define HEATER_RELAY_PIN  GPIO_NUM_25
#define RELAY_PIN_SEL     ((1ULL << MOTOR_RELAY_PIN) | (1ULL << HEATER_RELAY_PIN))

#define DHT11_PIN      GPIO_NUM_32
#define DHT_STALE_US       (30LL * 1000000LL)  // Sin lectura válida en 30 s -> la humedad se publica como null

#define PIN_SD_MISO       19
#define PIN_SD_MOSI       23
#define PIN_SD_CLK        18
#define PIN_CS_SD         5

#define PIN_MAX_MISO      27
#define PIN_MAX_CLK       14
#define PIN_CS_MAX6675    4

#define I2C_SDA_PIN       21
#define I2C_SCL_PIN       22
#define DS3231_I2C_ADDR   0x68

// --- Indicadores de estado ---
#define BUZZER_PIN        GPIO_NUM_33   // Buzzer (activo = intermitente)
#define LED_ACTIVE_PIN    GPIO_NUM_17   // LED rojo: proceso activo
#define LED_STOPPED_PIN   GPIO_NUM_16   // LED: proceso detenido
#define INDICATOR_PIN_SEL ((1ULL << BUZZER_PIN) | (1ULL << LED_ACTIVE_PIN) | (1ULL << LED_STOPPED_PIN))

#define BUZZER_HALF_PERIOD_MS     1000  // 1 s suena, 1 s no suena
#define INDICATOR_TASK_PERIOD_MS  100   // Frecuencia de actualización de indicadores

// --- Pulsado del motor (simula el pedal de la máquina de coser) ---
// 1 = el relé del motor se acciona con pulsos (reduce la velocidad)
// 0 = el relé del motor funciona de forma continua, como antes
#define MOTOR_PULSE_ENABLE        1
#define MOTOR_PULSE_PERIOD_MS     600
// A MAYOR ancho -> MAYOR velocidad del motor. Debe ser menor que MOTOR_PULSE_PERIOD_MS.
#define MOTOR_PULSE_ON_MS         100
// Resolución con la que la tarea actualiza el pin (ms). Con CONFIG_FREERTOS_HZ=100 el mínimo es 10 ms.
#define MOTOR_PULSE_STEP_MS       10

// --- Parámetros del proceso de tostado ---
// Ventana de histéresis: el calefactor se apaga a (consigna + 5) y se enciende a (consigna - 5)
#define ROAST_HYSTERESIS_C        5.0f

// 0 = el tiempo corre desde que se pulsa "Iniciar"
// 1 = el tiempo corre solo desde que se alcanza la temperatura de consigna por primera vez
#define ROAST_TIMER_FROM_SETPOINT 0

// Límites aceptados en modo manual
#define ROAST_TEMP_MIN_C          30.0f
#define ROAST_TEMP_MAX_C          250.0f
#define ROAST_TIME_MIN_S          10
#define ROAST_TIME_MAX_S          7200

// Umbrales de humedad relativa del aire (%) para clasificar el café verde
#define HUM_LIMIT_DRY             50.0f   // por debajo: MUY SECO
#define HUM_LIMIT_WET             65.0f   // por encima: MUY HUMEDO

// Parámetros del modo automático según humedad (valores de prueba)
#define AUTO_WET_TEMP_C           60.0f
#define AUTO_WET_TIME_S           (5 * 60)
#define AUTO_IDEAL_TEMP_C         65.0f
#define AUTO_IDEAL_TIME_S         (6 * 60)
#define AUTO_DRY_TEMP_C           55.0f
#define AUTO_DRY_TIME_S           (7 * 60)

// --- Registro en la tarjeta SD ---
#define MOUNT_POINT           "/sdcard"
// IMPORTANTE: nombres 8.3 (máximo 8 caracteres antes del punto), FatFs sin LFN.
// Se usan nombres NUEVOS para no mezclar el formato anterior (temps.csv / sesiones.csv)
// con el actual. Los archivos viejos quedan intactos en la tarjeta.
//
// telem.csv: UNA línea por muestra publicada (mismo seq y ts que la trama MQTT)
// sesion.csv: un registro por cada inicio de tostado
#define SESSIONS_FILE         MOUNT_POINT "/sesion.csv"
#define TEMPS_FILE            MOUNT_POINT "/telem.csv"

// Velocidad del bus SPI de la SD (400 kHz = la de la prueba de SD que funcionó)
#define SD_FREQ_KHZ           SDMMC_FREQ_PROBING
#define SD_MOUNT_RETRIES      3     // Intentos de montaje al arrancar
#define SD_WRITE_RETRIES      3     // Intentos por cada línea que se escribe
#define SD_MAX_CONSEC_FAIL    3     // 3 líneas seguidas fallidas -> se desmonta y se vuelve a montar
#define SD_REMOUNT_PERIOD_MS  5000  // Cada cuánto se reintenta montar si no hay tarjeta (sin reiniciar)

// 0 = se guarda TODA muestra (sesion_id = 0 cuando no hay tostado; en el PC se filtra por sesion_id)
// 1 = solo se guardan muestras mientras hay un tostado activo
#define SD_LOG_ONLY_WHILE_ROASTING 0

#define SESSIONS_HEADER  "sesion_id,ts_inicio,humedad_inicio_pct,modo,temp_consigna_C,tiempo_s"
#define TEMPS_HEADER     "seq,ts,temp_c,hum_pct,sesion_id"

// El seq se guarda en NVS cada SEQ_NVS_STEP muestras (evita desgaste de flash). Si no hay SD
// tras un reinicio, se retoma en (valor guardado + SEQ_NVS_STEP) para no repetir nunca un seq.
#define NVS_NAMESPACE         "tostador"
#define NVS_KEY_SEQ           "seq"
#define SEQ_NVS_STEP          30

#define QUEUE_LEN             10
#define SET_RTC_TIME_ON_BOOT  0

typedef enum {
    ROAST_IDLE = 0,
    ROAST_RUNNING,
    ROAST_DONE
} roast_state_t;

typedef enum {
    ROAST_MODE_NONE = 0,
    ROAST_MODE_MANUAL,
    ROAST_MODE_AUTO
} roast_mode_t;

typedef enum {
    HUM_DRY = 0,
    HUM_IDEAL,
    HUM_WET
} hum_class_t;

// Registro que se envía por el puerto serie (sin cambios)
typedef struct {
    uint64_t timestamp_ms;
    char     datetime[20];
    float    temp_max6675;
    uint8_t  max_status;
    float    humidity_dht;
    uint8_t  dht_status;
} datalog_entry_t;

// Una muestra de telemetría: es la misma que se publica por MQTT y se guarda en la SD
typedef struct {
    uint32_t seq;
    int64_t  ts;            // epoch UTC en segundos; 0 = hora no válida
    float    temp_c;
    bool     temp_ok;
    float    hum_pct;
    bool     hum_ok;
    uint32_t session_id;    // 0 si no hay tostado activo (solo se usa en la SD)
} telemetry_t;

// Eventos que se envían a la tarea que escribe en la SD
typedef enum {
    LOG_SESSION_START = 0,   // Se escribe en sesion.csv
    LOG_TEMP_SAMPLE          // Se escribe en telem.csv
} log_evt_type_t;

typedef struct {
    log_evt_type_t type;
    // Solo para LOG_SESSION_START
    uint32_t       session_id;
    int64_t        ts;             // epoch UTC del inicio
    float          humidity;       // < 0 si no había lectura válida
    roast_mode_t   mode;
    float          setpoint;
    uint32_t       total_s;
    // Solo para LOG_TEMP_SAMPLE
    telemetry_t    sample;
} sd_log_entry_t;

// Globales protegidas por Mutex (g_state_mutex)
static float g_temp_max = 0.0f;
static float g_humidity_dht = 0.0f;
static bool  g_max_error = false;
static bool  g_dht_error = false;
static bool  g_dht_valid_once = false;   // true cuando el DHT11 ya entregó al menos una lectura válida

static roast_state_t g_roast_state = ROAST_IDLE;
static roast_mode_t  g_roast_mode = ROAST_MODE_NONE;
static float         g_setpoint = 0.0f;
static uint32_t      g_total_s = 0;
static uint32_t      g_remaining_s = 0;
static bool          g_setpoint_reached = false;
static uint32_t      g_session_id = 0;   // Id de la última sesión iniciada (continúa tras reinicios)

// g_motor_state = estado LÓGICO del motor (proceso pide motor encendido).
// Con MOTOR_PULSE_ENABLE, el pin físico lo maneja vTaskMotorPulse generando pulsos.
static bool g_motor_state = false;
static bool g_heater_state = false;

static volatile bool sd_ok = false;               // true mientras la tarjeta está montada y responde
static sdmmc_card_t *g_card = NULL;
static volatile uint32_t g_sd_lines_ok = 0;       // Líneas guardadas correctamente (se muestra en la web)
static volatile uint32_t g_sd_lines_fail = 0;     // Líneas que no se pudieron guardar
static spi_device_handle_t max6675_dev;

// Número de muestra. Solo lo incrementa vTaskSensorAndControl (después de arrancar).
static uint32_t g_seq = 0;

// Tiempo
static volatile bool g_sntp_synced = false;   // true tras la primera sincronización SNTP
static bool          g_sntp_started = false;
static TaskHandle_t  g_timesync_task = NULL;

// Duración de la última escritura en la SD (µs), para medir que no retrasa el muestreo
static int64_t g_last_sd_write_us = 0;

static SemaphoreHandle_t g_state_mutex = NULL;
static SemaphoreHandle_t xSdMutex      = NULL;
static QueueHandle_t     xQueueSD      = NULL;
static QueueHandle_t     xQueueSerial  = NULL;
static QueueHandle_t     xQueueMQTT    = NULL;

// Estado del cliente MQTT
static esp_mqtt_client_handle_t g_mqtt_client = NULL;
static volatile bool            g_mqtt_connected = false;   // true mientras hay sesión con el broker
static bool                     g_mqtt_started = false;     // true cuando ya se llamó a esp_mqtt_client_start()

// =======================================================================
// CONTROLADOR SENSOR DHT11 (Únicamente Humedad Relativa)
// =======================================================================

// Lectura tomada SIN CAMBIOS del código donde el sensor sí funcionaba.
static esp_err_t dht11_read_humidity(gpio_num_t gpio, float *humidity) {
    uint8_t data[5] = {0};

    gpio_set_direction(gpio, GPIO_MODE_OUTPUT);
    gpio_set_level(gpio, 0);
    vTaskDelay(pdMS_TO_TICKS(20));
    gpio_set_level(gpio, 1);
    ets_delay_us(30);
    gpio_set_direction(gpio, GPIO_MODE_INPUT);

    uint16_t timeout = 0;
    while (gpio_get_level(gpio) == 1) {
        if (++timeout > 100) return ESP_ERR_TIMEOUT;
        ets_delay_us(1);
    }
    timeout = 0;
    while (gpio_get_level(gpio) == 0) {
        if (++timeout > 100) return ESP_ERR_TIMEOUT;
        ets_delay_us(1);
    }
    timeout = 0;
    while (gpio_get_level(gpio) == 1) {
        if (++timeout > 100) return ESP_ERR_TIMEOUT;
        ets_delay_us(1);
    }

    for (int i = 0; i < 40; i++) {
        timeout = 0;
        while (gpio_get_level(gpio) == 0) {
            if (++timeout > 100) return ESP_ERR_TIMEOUT;
            ets_delay_us(1);
        }

        uint32_t t_high = 0;
        while (gpio_get_level(gpio) == 1) {
            t_high++;
            ets_delay_us(1);
            if (t_high > 100) return ESP_ERR_TIMEOUT;
        }

        if (t_high > 40) {
            data[i / 8] |= (1 << (7 - (i % 8)));
        }
    }

    if (data[4] == ((data[0] + data[1] + data[2] + data[3]) & 0xFF)) {
        *humidity = (float)data[0] + (float)data[1] * 0.1f;
        return ESP_OK;
    }

    return ESP_ERR_INVALID_CRC;
}

// =======================================================================
// FUNCIONES DE HARDWARE (Relés, Indicadores, RTC DS3231, MAX6675)
// =======================================================================

void init_relay_gpios(void) {
    gpio_config_t io_conf = {
        .pin_bit_mask = RELAY_PIN_SEL,
        .mode = GPIO_MODE_OUTPUT,
        .pull_up_en = GPIO_PULLUP_DISABLE,
        .pull_down_en = GPIO_PULLDOWN_ENABLE,
        .intr_type = GPIO_INTR_DISABLE
    };
    gpio_config(&io_conf);
    gpio_set_level(MOTOR_RELAY_PIN, 0);
    gpio_set_level(HEATER_RELAY_PIN, 0);
}

void init_indicator_gpios(void) {
    gpio_config_t io_conf = {
        .pin_bit_mask = INDICATOR_PIN_SEL,
        .mode = GPIO_MODE_OUTPUT,
        .pull_up_en = GPIO_PULLUP_DISABLE,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type = GPIO_INTR_DISABLE
    };
    gpio_config(&io_conf);

    // Estado inicial: sistema detenido
    gpio_set_level(BUZZER_PIN, 0);
    gpio_set_level(LED_ACTIVE_PIN, 0);
    gpio_set_level(LED_STOPPED_PIN, 1);
}

// Cambia el estado de los dos relés. Debe llamarse con g_state_mutex tomado.
// - Calefactor: se maneja directamente (nivel continuo).
// - Motor: con MOTOR_PULSE_ENABLE solo se actualiza el estado lógico y la tarea
//          vTaskMotorPulse genera los pulsos. Si se pide apagar, el pin se baja
//          de inmediato para no esperar al siguiente paso de la tarea.
static void set_outputs_locked(bool motor, bool heater) {
    g_motor_state = motor;
    g_heater_state = heater;
#if MOTOR_PULSE_ENABLE
    if (!motor) {
        gpio_set_level(MOTOR_RELAY_PIN, 0);
    }
#else
    gpio_set_level(MOTOR_RELAY_PIN, motor ? 1 : 0);
#endif
    gpio_set_level(HEATER_RELAY_PIN, heater ? 1 : 0);
}

// ---------------------------- RTC DS3231 -------------------------------

static inline uint8_t bcd2dec(uint8_t v) { return ((v >> 4) * 10) + (v & 0x0F); }
static inline uint8_t dec2bcd(uint8_t v) { return ((v / 10) << 4) | (v % 10); }
static inline bool    bcd_ok(uint8_t v)  { return (v & 0x0F) <= 9 && (v >> 4) <= 9; }

// Escribe la hora (local) y limpia el flag OSF (registro 0x0F, bit 7) para indicar hora confiable.
static esp_err_t ds3231_set_time(const struct tm *t) {
    uint8_t d[8];
    d[0] = 0x00;
    d[1] = dec2bcd(t->tm_sec);
    d[2] = dec2bcd(t->tm_min);
    d[3] = dec2bcd(t->tm_hour);
    d[4] = dec2bcd(t->tm_wday + 1);
    d[5] = dec2bcd(t->tm_mday);
    d[6] = dec2bcd(t->tm_mon + 1);
    d[7] = dec2bcd(t->tm_year % 100);
    esp_err_t ret = i2c_master_write_to_device(I2C_NUM_0, DS3231_I2C_ADDR, d, sizeof(d), pdMS_TO_TICKS(I2C_TIMEOUT_MS));
    if (ret != ESP_OK) return ret;

    uint8_t clr[2] = {0x0F, 0x00};
    return i2c_master_write_to_device(I2C_NUM_0, DS3231_I2C_ADDR, clr, sizeof(clr), pdMS_TO_TICKS(I2C_TIMEOUT_MS));
}





// Escribe la hora y VERIFICA que el chip la guardó y que el reloj avanza.
static esp_err_t ds3231_set_time_verified(const struct tm *t) {
    // Asegura oscilador habilitado (EOSC=0; 0x1C es el valor por defecto)
    uint8_t ctrl[2] = {0x0E, 0x1C};
    esp_err_t r = i2c_master_write_to_device(I2C_NUM_0, DS3231_I2C_ADDR, ctrl, 2,
                                             pdMS_TO_TICKS(I2C_TIMEOUT_MS));
    ESP_LOGI(TAG, "DS3231 control: %s", esp_err_to_name(r));

    r = ds3231_set_time(t);
    ESP_LOGI(TAG, "DS3231 escritura de hora: %s", esp_err_to_name(r));
    if (r != ESP_OK) return r;

    vTaskDelay(pdMS_TO_TICKS(1200));   // el segundero debe haber avanzado

    uint8_t reg = 0x00, d[0x10];
    r = i2c_master_write_read_device(I2C_NUM_0, DS3231_I2C_ADDR, &reg, 1, d, sizeof(d),
                                     pdMS_TO_TICKS(I2C_TIMEOUT_MS));
    if (r != ESP_OK) {
        ESP_LOGE(TAG, "DS3231 lectura de verificación: %s", esp_err_to_name(r));
        return r;
    }
    ESP_LOGI(TAG, "DS3231 leído: seg=%02X min=%02X hora=%02X dia=%02X mes=%02X anio=%02X | ctrl=%02X status=%02X",
             d[0], d[1], d[2], d[4], d[5], d[6], d[0x0E], d[0x0F]);
    return (d[0x0F] & 0x80) ? ESP_FAIL : ESP_OK;   // OSF activo = no quedó bien
}




// Lee y VALIDA la hora. Devuelve ESP_OK solo si los registros son BCD válido y están en rango.
// *osf = true si el oscilador se detuvo (el RTC perdió la hora): la hora no es confiable.
static esp_err_t ds3231_get_time(struct tm *t, bool *osf) {
    uint8_t reg = 0x00;
    uint8_t d[0x10];   // Registros 0x00..0x0F (el 0x0F es el de estado)
    esp_err_t ret = i2c_master_write_read_device(I2C_NUM_0, DS3231_I2C_ADDR, &reg, 1, d, sizeof(d),
                                                 pdMS_TO_TICKS(I2C_TIMEOUT_MS));
    if (ret != ESP_OK) return ret;

    *osf = (d[0x0F] & 0x80) != 0;

    uint8_t sec = d[0] & 0x7F, min = d[1] & 0x7F, hour = d[2] & 0x3F;
    uint8_t mday = d[4] & 0x3F, mon = d[5] & 0x1F, year = d[6];

    bool fmt_ok = !(d[2] & 0x40)            // Solo modo de 24 h
               && bcd_ok(sec) && bcd_ok(min) && bcd_ok(hour)
               && bcd_ok(mday) && bcd_ok(mon) && bcd_ok(year);
    if (fmt_ok) {
        fmt_ok = bcd2dec(sec) <= 59 && bcd2dec(min) <= 59 && bcd2dec(hour) <= 23
              && bcd2dec(mday) >= 1 && bcd2dec(mday) <= 31
              && bcd2dec(mon) >= 1 && bcd2dec(mon) <= 12;
    }
    if (!fmt_ok) {
        static uint32_t bad = 0;
        if ((bad++ % 20) == 0) {   // Se avisa cada 20 lecturas para no llenar el log
            ESP_LOGW(TAG, "RTC: registros fuera de rango (00..06 = %02X %02X %02X %02X %02X %02X %02X). "
                          "Revisa cableado SDA/SCL, alimentación y GND del DS3231.",
                     d[0], d[1], d[2], d[3], d[4], d[5], d[6]);
        }
        return ESP_ERR_INVALID_RESPONSE;
    }

    t->tm_sec  = bcd2dec(sec);
    t->tm_min  = bcd2dec(min);
    t->tm_hour = bcd2dec(hour);
    t->tm_wday = (d[3] & 0x07) ? (int)(d[3] & 0x07) - 1 : 0;
    t->tm_mday = bcd2dec(mday);
    t->tm_mon  = bcd2dec(mon) - 1;
    t->tm_year = bcd2dec(year) + 100;
    t->tm_isdst = 0;
    return ESP_OK;
}

// Hora actual: epoch UTC (para MQTT/SD) y texto local "YYYY-MM-DD HH:MM:SS" (para web/serie).
// Fuente: RTC si es válido; si no, el reloj del sistema cuando ya hubo SNTP; si no, devuelve false
// con *epoch = 0. Se llama en el instante de la muestra (no al escribir ni al enviar).
static bool get_timestamp(int64_t *epoch, char *local, size_t len) {
    struct tm t = {0};
    bool osf = false;
    int64_t e = 0;
    bool ok = false;

    if (ds3231_get_time(&t, &osf) == ESP_OK && !osf) {
        t.tm_isdst = 0;
        e = (int64_t)mktime(&t);          // TZ=COT5: convierte hora local -> epoch UTC
        ok = (e >= EPOCH_MIN_VALID);
    }
    if (!ok && g_sntp_synced) {
        time_t now = time(NULL);
        e = (int64_t)now;
        localtime_r(&now, &t);
        ok = (e >= EPOCH_MIN_VALID);
    }

    if (!ok) {
        *epoch = 0;
        strlcpy(local, "SIN HORA VALIDA", len);
        return false;
    }
    *epoch = e;
    strftime(local, len, "%Y-%m-%d %H:%M:%S", &t);
    return true;
}

// epoch UTC -> "YYYY-MM-DDTHH:MM:SS-05:00" (hora local de Colombia con su zona).
// Si epoch <= 0 (hora no válida) devuelve cadena vacía.
static void format_iso8601(int64_t epoch, char *out, size_t len) {
    if (epoch <= 0) {
        out[0] = '\0';
        return;
    }
    time_t e = (time_t)epoch;
    struct tm t;
    localtime_r(&e, &t);
    size_t n = strftime(out, len, "%Y-%m-%dT%H:%M:%S", &t);
    strlcpy(out + n, TZ_ISO_SUFFIX, len - n);
}

// ---------------------------- MAX6675 ----------------------------------

static esp_err_t max6675_read(float *temp, uint8_t *status) {
    uint16_t raw_data = 0;
    uint8_t dummy_tx[2] = {0xFF, 0xFF};
    bool valid = false;
    uint16_t raw = 0;

    for (int i = 0; i < 3 && !valid; i++) {
        spi_transaction_t t = {
            .length = 16,
            .tx_buffer = dummy_tx,
            .rx_buffer = &raw_data,
        };
        esp_err_t ret = spi_device_transmit(max6675_dev, &t);
        if (ret != ESP_OK) {
            *temp = 0.0f; *status = 2; return ret;
        }
        raw = __builtin_bswap16(raw_data);
        valid = !(raw == 0x0000 || raw == 0xFFFF || (raw & 0x8000));
        if (!valid) vTaskDelay(pdMS_TO_TICKS(220));
    }

    if (!valid) { *temp = 0.0f; *status = 2; return ESP_ERR_INVALID_RESPONSE; }

    if (raw & 0x04) { *temp = 0.0f; *status = 1; }
    else { *temp = (raw >> 3) * 0.25f; *status = 0; }
    return ESP_OK;
}

// =======================================================================
// LÓGICA DE HUMEDAD Y PARÁMETROS DEL MODO AUTOMÁTICO
// =======================================================================

static hum_class_t classify_humidity(float h) {
    if (h < HUM_LIMIT_DRY) return HUM_DRY;
    if (h > HUM_LIMIT_WET) return HUM_WET;
    return HUM_IDEAL;
}

static const char *hum_class_text(hum_class_t c) {
    switch (c) {
        case HUM_DRY: return "MUY SECO (<10%)";
        case HUM_WET: return "MUY HUMEDO (>12%)";
        default:      return "IDEAL (10%-12%)";
    }
}

static void auto_params_for(hum_class_t c, float *temp_c, uint32_t *secs) {
    switch (c) {
        case HUM_DRY:
            *temp_c = AUTO_DRY_TEMP_C;
            *secs = AUTO_DRY_TIME_S;
            break;
        case HUM_WET:
            *temp_c = AUTO_WET_TEMP_C;
            *secs = AUTO_WET_TIME_S;
            break;
        default:
            *temp_c = AUTO_IDEAL_TEMP_C;
            *secs = AUTO_IDEAL_TIME_S;
            break;
    }
}

// =======================================================================
// NÚMERO DE MUESTRA (seq) PERSISTENTE EN NVS
// =======================================================================

static uint32_t seq_nvs_load(void) {
    nvs_handle_t h;
    uint32_t v = 0;
    if (nvs_open(NVS_NAMESPACE, NVS_READONLY, &h) == ESP_OK) {
        nvs_get_u32(h, NVS_KEY_SEQ, &v);
        nvs_close(h);
    }
    return v;
}

static void seq_nvs_save(uint32_t v) {
    nvs_handle_t h;
    if (nvs_open(NVS_NAMESPACE, NVS_READWRITE, &h) == ESP_OK) {
        nvs_set_u32(h, NVS_KEY_SEQ, v);
        nvs_commit(h);
        nvs_close(h);
    }
}

// =======================================================================
// REGISTRO EN SD: ARCHIVOS CSV
// =======================================================================

// Agrega una línea al final del archivo: fopen -> fprintf -> fflush -> fsync -> fclose,
// verificando cada paso y reintentando si falla. Mide cuánto tarda (g_last_sd_write_us).
// Devuelve true solo si la línea quedó realmente escrita.
static bool sd_append_line(const char *path, const char *line) {
    for (int attempt = 1; attempt <= SD_WRITE_RETRIES; attempt++) {
        int64_t t0 = esp_timer_get_time();
        FILE *f = fopen(path, "a");
        if (f) {
            int n_written = fprintf(f, "%s\n", line);
            int flush_res = fflush(f);
            int sync_res  = fsync(fileno(f));    // Fuerza el volcado a la tarjeta
            int close_res = fclose(f);
            if (sync_res != 0) {
                ESP_LOGW(TAG, "fsync devolvió error en %s (errno=%d); se acepta si fflush y fclose fueron OK", path, errno);
            }
            if (n_written > 0 && flush_res == 0 && close_res == 0) {
                g_last_sd_write_us = esp_timer_get_time() - t0;
                return true;
            }
            ESP_LOGW(TAG, "Escritura incompleta en %s (intento %d/%d, errno=%d)",
                     path, attempt, SD_WRITE_RETRIES, errno);
        } else {
            ESP_LOGW(TAG, "No se pudo abrir %s (intento %d/%d, errno=%d)",
                     path, attempt, SD_WRITE_RETRIES, errno);
        }
        vTaskDelay(pdMS_TO_TICKS(100));
    }
    return false;
}

// Crea el archivo con su encabezado si no existe o está vacío
static void sd_write_header_if_empty(const char *path, const char *header) {
    struct stat st;
    if (stat(path, &st) != 0 || st.st_size == 0) {
        if (sd_append_line(path, header)) {
            ESP_LOGI(TAG, "Archivo creado: %s", path);
        } else {
            ESP_LOGE(TAG, "No se pudo crear %s", path);
        }
    }
}

// Si un corte de energía dejó la última línea cortada (sin '\n'), se cierra para que la
// siguiente escritura no quede pegada a ella.
static void sd_close_partial_line(const char *path) {
    FILE *f = fopen(path, "rb");
    if (!f) return;
    bool partial = false;
    if (fseek(f, -1, SEEK_END) == 0) {
        partial = (fgetc(f) != '\n');
    }
    fclose(f);
    if (partial) {
        ESP_LOGW(TAG, "%s: última línea incompleta (corte de energía), se cierra", path);
        sd_append_line(path, "");
    }
}

// Devuelve el primer campo numérico de la ÚLTIMA línea completa del archivo (0 si solo hay
// encabezado). Lee solo los últimos ~200 bytes, así que es rápido aunque el archivo sea grande.
static uint32_t sd_last_id(const char *path) {
    FILE *f = fopen(path, "r");
    if (!f) return 0;

    char buf[200];
    fseek(f, 0, SEEK_END);
    long size = ftell(f);
    long off = (size > (long)sizeof(buf) - 1) ? size - ((long)sizeof(buf) - 1) : 0;
    fseek(f, off, SEEK_SET);
    size_t n = fread(buf, 1, sizeof(buf) - 1, f);
    fclose(f);
    buf[n] = '\0';

    // Si no termina en '\n', la última línea está cortada: se descarta
    if (n > 0 && buf[n - 1] != '\n') {
        char *cut = strrchr(buf, '\n');
        if (!cut) return 0;
        cut[1] = '\0';
        n = strlen(buf);
    }
    while (n > 0 && (buf[n - 1] == '\n' || buf[n - 1] == '\r')) buf[--n] = '\0';

    char *start = strrchr(buf, '\n');
    return (uint32_t)strtoul(start ? start + 1 : buf, NULL, 10);   // El encabezado da 0
}

// Prepara los dos archivos y devuelve el último sesion_id y el último seq guardados,
// para que la numeración continúe después de un reinicio.
static void sd_prepare_files(uint32_t *last_session, uint32_t *last_seq) {
    sd_write_header_if_empty(SESSIONS_FILE, SESSIONS_HEADER);
    sd_write_header_if_empty(TEMPS_FILE, TEMPS_HEADER);
    sd_close_partial_line(SESSIONS_FILE);
    sd_close_partial_line(TEMPS_FILE);
    *last_session = sd_last_id(SESSIONS_FILE);
    *last_seq     = sd_last_id(TEMPS_FILE);
}

// Lista los archivos de la raíz de la SD (sirve para comprobar que la tarjeta se lee)
static void sd_list_root(void) {
    DIR *d = opendir(MOUNT_POINT);
    if (!d) {
        ESP_LOGW(TAG, "No se pudo abrir la raíz de la SD (errno=%d)", errno);
        return;
    }
    ESP_LOGI(TAG, "Archivos en la SD:");
    struct dirent *de;
    while ((de = readdir(d)) != NULL) {
        char path[300];
        struct stat st;
        snprintf(path, sizeof(path), MOUNT_POINT "/%s", de->d_name);
        if (stat(path, &st) == 0) {
            ESP_LOGI(TAG, "  %s (%ld bytes)", de->d_name, (long)st.st_size);
        }
    }
    closedir(d);
}

// Prueba real de la tarjeta: escribe prueba.txt, lo vuelve a leer y compara.
// Si prueba.txt aparece al abrir la SD en el PC, la ESP32 sí puede escribir en ella.
static bool sd_self_test(void) {
    const char *path = MOUNT_POINT "/prueba.txt";   // Nombre 8.3
    const char *expected = "SD OK";
    char read_back[16] = {0};

    FILE *f = fopen(path, "w");
    if (!f) {
        ESP_LOGE(TAG, "PRUEBA SD: no se pudo crear %s (errno=%d)", path, errno);
        return false;
    }
    bool written = (fputs(expected, f) >= 0);
    if (fclose(f) != 0) written = false;

    f = written ? fopen(path, "r") : NULL;
    if (f) {
        if (!fgets(read_back, sizeof(read_back), f)) read_back[0] = '\0';
        fclose(f);
    }
    if (strcmp(read_back, expected) != 0) {
        ESP_LOGE(TAG, "PRUEBA SD: FALLÓ la escritura o la lectura (errno=%d)", errno);
        return false;
    }
    ESP_LOGI(TAG, "PRUEBA SD: OK (escritura y lectura correctas)");
    return true;
}

// Monta la SD y deja listos los archivos. Se puede llamar las veces que haga falta:
// al arrancar y cada SD_REMOUNT_PERIOD_MS mientras no haya tarjeta (sin reiniciar el equipo).
static bool sd_try_mount(uint32_t *last_seq_out) {
    xSemaphoreTake(xSdMutex, portMAX_DELAY);

    esp_vfs_fat_sdmmc_mount_config_t mount_config = {
        .format_if_mount_failed = false,
        .max_files = 5,
        .allocation_unit_size = 16 * 1024,
    };
    sdmmc_host_t host = SDSPI_HOST_DEFAULT();
    host.slot = SPI2_HOST;
    host.max_freq_khz = SD_FREQ_KHZ;   // 400 kHz, como en la prueba de SD que funcionó

    sdspi_device_config_t slot_config = SDSPI_DEVICE_CONFIG_DEFAULT();
    slot_config.gpio_cs = PIN_CS_SD;
    slot_config.host_id = SPI2_HOST;

    sdmmc_card_t *card = NULL;
    esp_err_t r = esp_vfs_fat_sdspi_mount(MOUNT_POINT, &host, &slot_config, &mount_config, &card);
    if (r != ESP_OK) {
        if (r == ESP_FAIL) {
            ESP_LOGE(TAG, "SD: no se pudo montar el sistema de archivos. La tarjeta debe estar en FAT32 (máx. 32 GB).");
        } else {
            ESP_LOGE(TAG, "SD: falla de comunicación SPI (%s). Revisa cableado, alimentación (3,3 V/5 V según el módulo) y que la tarjeta esté bien insertada.",
                     esp_err_to_name(r));
        }
        xSemaphoreGive(xSdMutex);
        return false;
    }

    g_card = card;
    ESP_LOGI(TAG, "SD montada correctamente.");
    sdmmc_card_print_info(stdout, card);

    if (!sd_self_test()) {
        esp_vfs_fat_sdcard_unmount(MOUNT_POINT, card);
        g_card = NULL;
        xSemaphoreGive(xSdMutex);
        return false;
    }

    uint32_t last_session = 0, last_seq = 0;
    sd_prepare_files(&last_session, &last_seq);

    // Si no se pudieron crear los archivos, la tarjeta no sirve para guardar (protegida, llena o con mal contacto)
    struct stat st;
    if (stat(TEMPS_FILE, &st) != 0 || stat(SESSIONS_FILE, &st) != 0) {
        ESP_LOGE(TAG, "SD montada, pero NO se pudieron crear los archivos CSV (¿protegida contra escritura, llena o con mal contacto?)");
        esp_vfs_fat_sdcard_unmount(MOUNT_POINT, card);
        g_card = NULL;
        xSemaphoreGive(xSdMutex);
        return false;
    }
    sd_list_root();

    xSemaphoreTake(g_state_mutex, portMAX_DELAY);
    if (last_session > g_session_id) g_session_id = last_session;
    xSemaphoreGive(g_state_mutex);

    ESP_LOGI(TAG, "SD lista. Última sesión: %lu | último seq: %lu",
             (unsigned long)last_session, (unsigned long)last_seq);
    if (last_seq_out) *last_seq_out = last_seq;

    sd_ok = true;
    xSemaphoreGive(xSdMutex);
    return true;
}

static void sd_unmount(void) {
    xSemaphoreTake(xSdMutex, portMAX_DELAY);
    if (g_card) {
        esp_vfs_fat_sdcard_unmount(MOUNT_POINT, g_card);
        g_card = NULL;
    }
    sd_ok = false;
    xSemaphoreGive(xSdMutex);
    ESP_LOGW(TAG, "SD desmontada (fallas de escritura o tarjeta retirada). Se reintentará montar cada %d s.",
             SD_REMOUNT_PERIOD_MS / 1000);
}

// sesion_id,ts_inicio,humedad_inicio_pct,modo,temp_consigna_C,tiempo_s
static void format_session_csv(const sd_log_entry_t *e, char *out, size_t len) {
    char hum[12] = "";   // Vacío = sin lectura válida
    if (e->humidity >= 0.0f) {
        snprintf(hum, sizeof(hum), "%.1f", e->humidity);
    }
    char ts[32];
    format_iso8601(e->ts, ts, sizeof(ts));
    snprintf(out, len, "%lu,%s,%s,%s,%.1f,%lu",
             (unsigned long)e->session_id,
             ts,
             hum,
             (e->mode == ROAST_MODE_AUTO) ? "AUTOMATICO" : "MANUAL",
             e->setpoint,
             (unsigned long)e->total_s);
}

// seq,ts,temp_c,hum_pct,sesion_id   (campo vacío = sensor con falla)
static void format_sample_csv(const telemetry_t *s, char *out, size_t len) {
    char temp[12] = "";
    char hum[12] = "";
    if (s->temp_ok) snprintf(temp, sizeof(temp), "%.2f", s->temp_c);
    if (s->hum_ok)  snprintf(hum, sizeof(hum), "%.1f", s->hum_pct);
    char ts[32];
    format_iso8601(s->ts, ts, sizeof(ts));
    snprintf(out, len, "%lu,%s,%s,%s,%lu",
             (unsigned long)s->seq,
             ts,
             temp, hum,
             (unsigned long)s->session_id);
}

// =======================================================================
// SERVIDOR WEB Y HTML
// =======================================================================

static const char html_page[] =
"<!DOCTYPE html><html><head><meta charset='UTF-8'>"
"<meta name='viewport' content='width=device-width, initial-scale=1.0'>"
"<title>Control de Tostado ESP32</title>"
"<style>"
"body { font-family: Arial, sans-serif; background: #121212; color: #fff; text-align: center; margin: 0; padding: 20px; }"
".card { background: #1e1e1e; padding: 20px; border-radius: 12px; margin: 15px auto; max-width: 420px; box-shadow: 0 4px 10px rgba(0,0,0,0.5); }"
"h1 { color: #ff9800; font-size: 22px; }"
".grid { display: flex; justify-content: space-around; gap: 10px; }"
".box { flex: 1; background: #2a2a2a; padding: 12px; border-radius: 8px; }"
".val { font-size: 28px; font-weight: bold; margin: 5px 0; }"
".temp-color { color: #00e676; }"
".hum-color { color: #00bcd4; }"
".time-txt { font-size: 22px; color: #03a9f4; font-weight: bold; margin-top: 5px; }"
".btn { background: #333; color: white; border: none; padding: 12px 20px; margin: 5px; font-size: 16px; border-radius: 6px; cursor: pointer; transition: 0.3s; }"
".btn:hover { background: #555; }"
".btn-active { background: #2196f3; font-weight: bold; }"
".btn-on { background: #4caf50; }"
".btn-off { background: #f44336; }"
".btn:disabled { opacity: 0.4; cursor: not-allowed; }"
".status-badge { display: inline-block; padding: 6px 12px; border-radius: 12px; font-size: 13px; margin-top: 5px; font-weight: bold; }"
".badge-on { background: #2e7d32; color: #fff; }"
".badge-off { background: #c62828; color: #fff; }"
".badge-err { background: #d32f2f; color: #fff; }"
".badge-warn { background: #ef6c00; color: #fff; }"
".note { background: #2a2a2a; border-left: 4px solid #ff9800; padding: 10px; border-radius: 6px; font-size: 14px; text-align: left; margin-bottom: 12px; }"
"label { display: block; margin-top: 10px; font-size: 14px; color: #bbb; }"
"input[type=number] { width: 140px; padding: 10px; font-size: 18px; text-align: center; border-radius: 6px; border: 1px solid #555; background: #2a2a2a; color: #fff; margin-top: 4px; }"
"input:disabled { opacity: 0.4; }"
".info-line { margin-top: 8px; font-size: 14px; color: #ddd; }"
"</style></head><body>"
"<h1>Control de Tostado de Café</h1>"

"<div class='card'>"
"  <div>Hora del Sistema (RTC)</div>"
"  <div class='time-txt' id='rtc-time'>--:--:--</div>"
"</div>"

"<div class='card'>"
"  <div>Tarjeta SD</div>"
"  <div class='time-txt' id='sd-state'>--</div>"
"  <div class='info-line' id='sd-info'>-</div>"
"</div>"

"<div class='card'>"
"  <h3>Mediciones Ambientales</h3>"
"  <div class='grid'>"
"    <div class='box'>"
"      <small>Temp. Termocupla</small>"
"      <div class='val temp-color' id='temp-max'>--.- °C</div>"
"      <div id='st-max'></div>"
"    </div>"
"    <div class='box'>"
"      <small>Humedad Aire (DHT11)</small>"
"      <div class='val hum-color' id='hum-dht'>-- %</div>"
"      <div id='st-dht'></div>"
"    </div>"
"  </div>"
"</div>"

"<div class='card'>"
"  <h3>Proceso de Tostado</h3>"
"  <div class='note'>El proceso de tostado está calibrado para <b>100 gramos</b> de la especie <b>Café Arábigo (Coffea arabica)</b>.</div>"
"  <button id='tab-manual' class='btn btn-active' onclick='showTab(`manual`)'>Manual</button>"
"  <button id='tab-auto' class='btn' onclick='showTab(`auto`)'>Automático</button>"

"  <div id='panel-manual'>"
"    <label>Temperatura de tostado (°C)</label>"
"    <input type='number' id='in-temp' value='70' min='30' max='250' step='1'>"
"    <label>Tiempo de tostado (minutos)</label>"
"    <input type='number' id='in-time' value='5' min='1' max='120' step='0.5'><br><br>"
"    <button id='btn-start-manual' class='btn btn-on' onclick='startManual()'>Iniciar</button>"
"  </div>"

"  <div id='panel-auto' style='display:none'>"
"    <div class='info-line'>Humedad actual: <b id='auto-hum'>--</b></div>"
"    <div class='info-line'>Parámetros según humedad:<br><b id='auto-params'>--</b></div><br>"
"    <button id='btn-start-auto' class='btn btn-on' onclick='startAuto()'>Iniciar</button>"
"  </div>"
"</div>"

"<div class='card'>"
"  <h3>Estado del Proceso</h3>"
"  <span id='proc-state' class='status-badge badge-off'>DETENIDO</span>"
"  <div class='info-line' id='proc-info'>-</div>"
"  <div class='time-txt' id='proc-remaining'>--:--</div>"
"  <button id='btn-stop' class='btn btn-off' onclick='stopRoast()' disabled>Detener</button>"
"</div>"

"<script>"
"let currentTab = 'manual';"
"let prevState = 'IDLE';"
"function showTab(t) {"
"  currentTab = t;"
"  document.getElementById('panel-manual').style.display = (t === 'manual') ? 'block' : 'none';"
"  document.getElementById('panel-auto').style.display = (t === 'auto') ? 'block' : 'none';"
"  document.getElementById('tab-manual').className = 'btn ' + (t === 'manual' ? 'btn-active' : '');"
"  document.getElementById('tab-auto').className = 'btn ' + (t === 'auto' ? 'btn-active' : '');"
"}"
"function fmt(s) {"
"  s = Math.max(0, Math.round(s));"
"  let m = Math.floor(s / 60), r = s % 60;"
"  return String(m).padStart(2, '0') + ':' + String(r).padStart(2, '0');"
"}"
"async function api(url) {"
"  try {"
"    let r = await fetch(url);"
"    let j = await r.json();"
"    if (!j.ok) alert(j.msg);"
"  } catch(e) { alert('Error de comunicación con el equipo'); }"
"  updateStatus();"
"}"
"function startManual() {"
"  let t = parseFloat(document.getElementById('in-temp').value);"
"  let m = parseFloat(document.getElementById('in-time').value);"
"  if (isNaN(t) || isNaN(m)) { alert('Ingresa una temperatura y un tiempo válidos'); return; }"
"  api('/api/start?mode=manual&temp=' + t + '&time=' + Math.round(m * 60));"
"}"
"function startAuto() { api('/api/start?mode=auto'); }"
"function stopRoast() { api('/api/stop'); }"
"async function updateStatus() {"
"  try {"
"    let res = await fetch('/api/status');"
"    let data = await res.json();"
"    document.getElementById('rtc-time').innerText = data.rtc_time;"
"    let sdEl = document.getElementById('sd-state');"
"    if (data.sd_ok) { sdEl.innerText = 'LISTA'; sdEl.style.color = '#00e676'; }"
"    else { sdEl.innerText = 'SIN TARJETA / ERROR'; sdEl.style.color = '#ef5350'; }"
"    document.getElementById('sd-info').innerText = 'Líneas guardadas: ' + data.sd_lines + ' | Fallos: ' + data.sd_fail;"
"    if (data.max_err) {"
"      document.getElementById('temp-max').innerText = 'ERR';"
"      document.getElementById('st-max').innerHTML = `<span class='status-badge badge-err'>Error MAX</span>`;"
"    } else {"
"      document.getElementById('temp-max').innerText = data.temp_max.toFixed(1) + ' °C';"
"      document.getElementById('st-max').innerText = '';"
"    }"
"    if (data.dht_err) {"
"      document.getElementById('hum-dht').innerText = 'ERR';"
"      document.getElementById('st-dht').innerHTML = `<span class='status-badge badge-err'>Error DHT</span>`;"
"      document.getElementById('auto-hum').innerText = 'Sin lectura';"
"    } else {"
"      document.getElementById('hum-dht').innerText = data.humidity.toFixed(0) + ' %';"
"      let badgeClass = 'badge-on';"
"      if (data.hum_state.includes('SECO')) badgeClass = 'badge-warn';"
"      else if (data.hum_state.includes('HUMEDO')) badgeClass = 'badge-err';"
"      document.getElementById('st-dht').innerHTML = `<span class='status-badge ${badgeClass}'>${data.hum_state}</span>`;"
"      document.getElementById('auto-hum').innerText = data.humidity.toFixed(0) + ' % - ' + data.hum_state;"
"    }"
"    if (data.auto_temp > 0) {"
"      document.getElementById('auto-params').innerText = data.auto_temp.toFixed(0) + ' °C durante ' + data.auto_min.toFixed(0) + ' min';"
"    } else {"
"      document.getElementById('auto-params').innerText = 'Esperando lectura de humedad...';"
"    }"
"    let running = (data.state === 'RUNNING');"
"    if (running && prevState !== 'RUNNING') showTab(data.mode === 'AUTO' ? 'auto' : 'manual');"
"    prevState = data.state;"
"    let badge = document.getElementById('proc-state');"
"    let info = document.getElementById('proc-info');"
"    if (running) {"
"      badge.className = 'status-badge badge-on';"
"      badge.innerText = 'EN PROCESO';"
"      info.innerText = 'Modo ' + (data.mode === 'AUTO' ? 'Automático' : 'Manual') + ' | Objetivo: ' + data.setpoint.toFixed(0) + ' °C | Fase: ' + data.phase;"
"      document.getElementById('proc-remaining').innerText = fmt(data.remaining_s) + ' restantes';"
"    } else if (data.state === 'DONE') {"
"      badge.className = 'status-badge badge-warn';"
"      badge.innerText = 'FINALIZADO';"
"      info.innerText = 'El tostado terminó. Motor y calefactor apagados.';"
"      document.getElementById('proc-remaining').innerText = '00:00';"
"    } else {"
"      badge.className = 'status-badge badge-off';"
"      badge.innerText = 'DETENIDO';"
"      info.innerText = 'Sin proceso activo.';"
"      document.getElementById('proc-remaining').innerText = '--:--';"
"    }"
"    document.getElementById('btn-start-manual').disabled = running;"
"    document.getElementById('btn-start-auto').disabled = running;"
"    document.getElementById('in-temp').disabled = running;"
"    document.getElementById('in-time').disabled = running;"
"    document.getElementById('btn-stop').disabled = !running;"
"  } catch(e) { console.error(e); }"
"}"
"setInterval(updateStatus, 1500);"
"updateStatus();"
"</script></body></html>";

static esp_err_t reply_json(httpd_req_t *req, const char *status, const char *json) {
    httpd_resp_set_status(req, status);
    httpd_resp_set_type(req, "application/json");
    return httpd_resp_send(req, json, HTTPD_RESP_USE_STRLEN);
}

static esp_err_t reply_error(httpd_req_t *req, const char *status, const char *msg) {
    char out[192];
    snprintf(out, sizeof(out), "{\"ok\":false,\"msg\":\"%s\"}", msg);
    return reply_json(req, status, out);
}

static esp_err_t root_get_handler(httpd_req_t *req) {
    httpd_resp_set_type(req, "text/html");
    return httpd_resp_send(req, html_page, HTTPD_RESP_USE_STRLEN);
}

static esp_err_t status_get_handler(httpd_req_t *req) {
    char json_response[640];
    char rtc_buf[20];
    int64_t now_epoch;

    // Se lee antes de tomar g_state_mutex para no anidar mutex
    get_timestamp(&now_epoch, rtc_buf, sizeof(rtc_buf));

    xSemaphoreTake(g_state_mutex, portMAX_DELAY);

    hum_class_t hc = classify_humidity(g_humidity_dht);
    const char *hum_state_str = hum_class_text(hc);

    // Vista previa de los parámetros del modo automático según la humedad actual
    float auto_t = 0.0f;
    uint32_t auto_s = 0;
    if (g_dht_valid_once) {
        auto_params_for(hc, &auto_t, &auto_s);
    }

    const char *state_str = "IDLE";
    if (g_roast_state == ROAST_RUNNING) state_str = "RUNNING";
    else if (g_roast_state == ROAST_DONE) state_str = "DONE";

    const char *mode_str = "NONE";
    if (g_roast_mode == ROAST_MODE_MANUAL) mode_str = "MANUAL";
    else if (g_roast_mode == ROAST_MODE_AUTO) mode_str = "AUTO";

    const char *phase_str = "-";
    if (g_roast_state == ROAST_RUNNING) {
        if (g_max_error) phase_str = "ERROR SENSOR";
        else if (!g_setpoint_reached) phase_str = "CALENTANDO";
        else phase_str = "MANTENIENDO";
    }

    snprintf(json_response, sizeof(json_response),
             "{\"temp_max\":%.2f,\"max_err\":%s,\"humidity\":%.1f,\"dht_err\":%s,\"hum_state\":\"%s\","
             "\"state\":\"%s\",\"mode\":\"%s\",\"phase\":\"%s\",\"setpoint\":%.1f,"
             "\"total_s\":%lu,\"remaining_s\":%lu,\"auto_temp\":%.1f,\"auto_min\":%.1f,\"rtc_time\":\"%s\","
             "\"sd_ok\":%s,\"sd_lines\":%lu,\"sd_fail\":%lu}",
             g_temp_max, g_max_error ? "true" : "false",
             g_humidity_dht, g_dht_error ? "true" : "false",
             hum_state_str,
             state_str, mode_str, phase_str, g_setpoint,
             (unsigned long)g_total_s, (unsigned long)g_remaining_s,
             auto_t, (float)auto_s / 60.0f,
             rtc_buf,
             sd_ok ? "true" : "false",
             (unsigned long)g_sd_lines_ok, (unsigned long)g_sd_lines_fail);
    xSemaphoreGive(g_state_mutex);

    httpd_resp_set_type(req, "application/json");
    return httpd_resp_send(req, json_response, HTTPD_RESP_USE_STRLEN);
}

// /api/start?mode=manual&temp=70&time=300   (time en segundos)
// /api/start?mode=auto
static esp_err_t start_handler(httpd_req_t *req) {
    char buf[96] = {0};
    char mode_str[12] = {0}, temp_str[16] = {0}, time_str[16] = {0};

    if (httpd_req_get_url_query_str(req, buf, sizeof(buf)) != ESP_OK ||
        httpd_query_key_value(buf, "mode", mode_str, sizeof(mode_str)) != ESP_OK) {
        return reply_error(req, "400 Bad Request", "Solicitud inválida");
    }

    roast_mode_t mode;
    float temp_c = 0.0f;
    uint32_t secs = 0;

    if (strcmp(mode_str, "manual") == 0) {
        mode = ROAST_MODE_MANUAL;
        if (httpd_query_key_value(buf, "temp", temp_str, sizeof(temp_str)) != ESP_OK ||
            httpd_query_key_value(buf, "time", time_str, sizeof(time_str)) != ESP_OK) {
            return reply_error(req, "400 Bad Request", "Faltan la temperatura o el tiempo");
        }
        temp_c = strtof(temp_str, NULL);
        long t = strtol(time_str, NULL, 10);
        if (temp_c < ROAST_TEMP_MIN_C || temp_c > ROAST_TEMP_MAX_C) {
            return reply_error(req, "400 Bad Request", "Temperatura fuera de rango (30 a 250 °C)");
        }
        if (t < ROAST_TIME_MIN_S || t > ROAST_TIME_MAX_S) {
            return reply_error(req, "400 Bad Request", "Tiempo fuera de rango (10 s a 120 min)");
        }
        secs = (uint32_t)t;
    } else if (strcmp(mode_str, "auto") == 0) {
        mode = ROAST_MODE_AUTO;
    } else {
        return reply_error(req, "400 Bad Request", "Modo desconocido");
    }

    const char *err = NULL;

    // Hora de inicio de la sesión (se lee antes de tomar g_state_mutex para no anidar mutex)
    int64_t start_ts;
    char start_local[20];
    get_timestamp(&start_ts, start_local, sizeof(start_local));

    sd_log_entry_t ev = {0};
    bool session_started = false;

    xSemaphoreTake(g_state_mutex, portMAX_DELAY);
    if (g_roast_state == ROAST_RUNNING) {
        err = "Ya hay un proceso en marcha";
    } else if (g_max_error) {
        err = "Error en la termocupla MAX6675, no se puede iniciar";
    } else if (mode == ROAST_MODE_AUTO && !g_dht_valid_once) {
        err = "Aún no hay lectura válida de humedad";
    } else {
        if (mode == ROAST_MODE_AUTO) {
            // Los parámetros se fijan con la humedad medida en el momento de iniciar
            auto_params_for(classify_humidity(g_humidity_dht), &temp_c, &secs);
        }
        g_roast_mode = mode;
        g_setpoint = temp_c;
        g_total_s = secs;
        g_remaining_s = secs;
        g_setpoint_reached = false;
        g_session_id++;
        g_roast_state = ROAST_RUNNING;
        // Arranque: motor encendido y calefactor encendido hasta llegar a la temperatura
        set_outputs_locked(true, true);

        // Datos de la sesión que se guardarán en sesion.csv
        ev.type = LOG_SESSION_START;
        ev.session_id = g_session_id;
        ev.ts = start_ts;
        ev.humidity = g_dht_valid_once ? g_humidity_dht : -1.0f;
        ev.mode = mode;
        ev.setpoint = temp_c;
        ev.total_s = secs;
        session_started = true;
    }
    xSemaphoreGive(g_state_mutex);

    if (err) {
        return reply_error(req, "409 Conflict", err);
    }

    // Se envía a la tarea de la SD fuera del mutex para no bloquear el control
    if (sd_ok && session_started) {
        if (xQueueSend(xQueueSD, &ev, pdMS_TO_TICKS(100)) != pdTRUE) {
            ESP_LOGW(TAG, "Cola SD llena: no se registró el inicio de la sesión %lu",
                     (unsigned long)ev.session_id);
        }
    }

    ESP_LOGI(TAG, "Tostado iniciado (sesión %lu): %s, %.1f C, %lu s",
             (unsigned long)ev.session_id,
             (mode == ROAST_MODE_AUTO) ? "AUTO" : "MANUAL", temp_c, (unsigned long)secs);
    return reply_json(req, "200 OK", "{\"ok\":true}");
}

static esp_err_t stop_handler(httpd_req_t *req) {
    xSemaphoreTake(g_state_mutex, portMAX_DELAY);
    set_outputs_locked(false, false);
    g_roast_state = ROAST_IDLE;
    g_roast_mode = ROAST_MODE_NONE;
    g_remaining_s = 0;
    g_setpoint_reached = false;
    xSemaphoreGive(g_state_mutex);

    ESP_LOGI(TAG, "Tostado detenido por el usuario.");
    return reply_json(req, "200 OK", "{\"ok\":true}");
}

httpd_handle_t start_webserver(void) {
    httpd_config_t config = HTTPD_DEFAULT_CONFIG();
    config.stack_size = 8192;
    httpd_handle_t server = NULL;

    if (httpd_start(&server, &config) == ESP_OK) {
        httpd_uri_t uri_root = { .uri = "/", .method = HTTP_GET, .handler = root_get_handler };
        httpd_uri_t uri_status = { .uri = "/api/status", .method = HTTP_GET, .handler = status_get_handler };
        httpd_uri_t uri_start = { .uri = "/api/start", .method = HTTP_GET, .handler = start_handler };
        httpd_uri_t uri_stop = { .uri = "/api/stop", .method = HTTP_GET, .handler = stop_handler };

        httpd_register_uri_handler(server, &uri_root);
        httpd_register_uri_handler(server, &uri_status);
        httpd_register_uri_handler(server, &uri_start);
        httpd_register_uri_handler(server, &uri_stop);
    }
    return server;
}

// =======================================================================
// SNTP: ajusta el RTC cuando hay red (el RTC sigue siendo el respaldo sin red)
// =======================================================================

// Se ejecuta en el contexto de lwIP: solo avisa a vTaskTimeSync (poca pila disponible aquí)
static void sntp_sync_cb(struct timeval *tv) {
    g_sntp_synced = true;
    if (g_timesync_task) {
        xTaskNotifyGive(g_timesync_task);
    }
}

static void vTaskTimeSync(void *pv) {
    while (1) {
        ulTaskNotifyTake(pdTRUE, portMAX_DELAY);

        time_t ntp_now = time(NULL);

        struct tm rtc_t = {0};
        bool osf = false;
        bool rtc_ok = (ds3231_get_time(&rtc_t, &osf) == ESP_OK) && !osf;
        int64_t rtc_epoch = 0;
        if (rtc_ok) {
            rtc_t.tm_isdst = 0;
            rtc_epoch = (int64_t)mktime(&rtc_t);
        }

        struct tm local;
        localtime_r(&ntp_now, &local);
        esp_err_t r = ds3231_set_time(&local);

        if (r != ESP_OK) {
            ESP_LOGE(TAG, "SNTP: no se pudo escribir el RTC (%s)", esp_err_to_name(r));
        } else if (rtc_ok) {
            ESP_LOGI(TAG, "SNTP: RTC ajustado. RTC=%lld NTP=%lld desfase(RTC-NTP)=%lld s",
                     (long long)rtc_epoch, (long long)ntp_now, (long long)(rtc_epoch - (int64_t)ntp_now));
        } else {
            ESP_LOGI(TAG, "SNTP: RTC inicializado desde NTP (antes sin hora válida). NTP=%lld",
                     (long long)ntp_now);
        }
    }
}

static void sntp_start_once(void) {
    if (g_sntp_started) return;
    g_sntp_started = true;
    esp_sntp_setoperatingmode(ESP_SNTP_OPMODE_POLL);
    esp_sntp_setservername(0, NTP_SERVER);
    sntp_set_time_sync_notification_cb(sntp_sync_cb);
    esp_sntp_init();
}

// =======================================================================
// MQTT (publicación hacia el broker Mosquitto de la Raspberry Pi)
// =======================================================================

static void mqtt_event_handler(void *handler_args, esp_event_base_t base, int32_t event_id, void *event_data) {
    switch ((esp_mqtt_event_id_t)event_id) {
        case MQTT_EVENT_CONNECTED:
            g_mqtt_connected = true;
            ESP_LOGI(TAG, "Conectado exitosamente al Broker MQTT");
            // Avisa que el nodo está en línea (si se cae sin avisar, el broker publica "offline")
            esp_mqtt_client_publish(g_mqtt_client, MQTT_TOPIC_STATUS, "online", 0, 1, 1);
            break;
        case MQTT_EVENT_DISCONNECTED:
            g_mqtt_connected = false;
            ESP_LOGW(TAG, "Desconectado del Broker MQTT (se reintentará solo)");
            break;
        case MQTT_EVENT_ERROR:
            ESP_LOGE(TAG, "Error en cliente MQTT");
            break;
        default:
            break;
    }
}

// Crea el cliente MQTT (todavía sin conectar; se inicia cuando el Wi-Fi obtiene IP)
static void mqtt_init(void) {
    esp_mqtt_client_config_t mqtt_cfg = {
        .broker.address.uri = MQTT_BROKER_URL,
        .credentials.client_id = MQTT_CLIENT_ID,
        .credentials.username = MQTT_USERNAME,
        .credentials.authentication.password = MQTT_PASSWORD,
        .session.keepalive = MQTT_KEEPALIVE_S,
        .session.last_will = {
            .topic = MQTT_TOPIC_STATUS,
            .msg = "offline",
            .msg_len = 7,
            .qos = 1,
            .retain = 1,
        },
        .network.reconnect_timeout_ms = 5000,
        // Prioridad por debajo de la tarea de sensores (5) y del motor (4), para no
        // interferir con la lectura temporizada del DHT11 ni con los pulsos del motor.
        .task.priority = 3,
    };

    g_mqtt_client = esp_mqtt_client_init(&mqtt_cfg);
    if (g_mqtt_client == NULL) {
        ESP_LOGE(TAG, "No se pudo crear el cliente MQTT");
        return;
    }
    esp_mqtt_client_register_event(g_mqtt_client, ESP_EVENT_ANY_ID, mqtt_event_handler, NULL);
}

// Se llama cuando el Wi-Fi obtiene IP. Solo la primera vez arranca el cliente;
// después el propio cliente MQTT se reconecta si se cae el Wi-Fi o el broker.
static void mqtt_start_once(void) {
    if (g_mqtt_client != NULL && !g_mqtt_started) {
        g_mqtt_started = true;
        esp_mqtt_client_start(g_mqtt_client);
    }
}

// Publica cada muestra de telemetría (la misma que se guarda en la SD).
// Corre con prioridad baja y recibe las muestras por cola: si la red se bloquea, el control
// del tostado y el muestreo no se enteran. Si no hay conexión la muestra no se publica
// (queda en la SD con su seq).
static void vTaskMQTT(void *pv) {
    telemetry_t s;
    char json[160];
    char temp_s[16], hum_s[16];

    while (1) {
        if (xQueueReceive(xQueueMQTT, &s, portMAX_DELAY) != pdTRUE) continue;

        if (!g_mqtt_connected || g_mqtt_client == NULL) {
            ESP_LOGW(TAG, "MQTT sin conexión: muestra seq=%lu no publicada (queda en la SD)",
                     (unsigned long)s.seq);
            continue;
        }

        // Un sensor con falla se publica como null (no como 0.0, que parecería una medida real)
        if (s.temp_ok) snprintf(temp_s, sizeof(temp_s), "%.2f", s.temp_c);
        else           strlcpy(temp_s, "null", sizeof(temp_s));
        if (s.hum_ok)  snprintf(hum_s, sizeof(hum_s), "%.1f", s.hum_pct);
        else           strlcpy(hum_s, "null", sizeof(hum_s));

        // Fecha y hora legible (ISO 8601 con zona); null si no hay hora válida
        char ts_s[40];
        if (s.ts > 0) {
            char iso[32];
            format_iso8601(s.ts, iso, sizeof(iso));
            snprintf(ts_s, sizeof(ts_s), "\"%s\"", iso);
        } else {
            strlcpy(ts_s, "null", sizeof(ts_s));
        }

        snprintf(json, sizeof(json),
                 "{\"v\":%d,\"device_id\":\"%s\",\"seq\":%lu,\"ts\":%s,\"temp_c\":%s,\"hum_pct\":%s}",
                 PAYLOAD_VERSION, DEVICE_ID, (unsigned long)s.seq, ts_s, temp_s, hum_s);

        int msg_id = esp_mqtt_client_publish(g_mqtt_client, MQTT_TOPIC_TELEMETRY, json, 0,
                                             MQTT_QOS_TELEMETRY, 0);
        if (msg_id < 0) {
            ESP_LOGW(TAG, "MQTT: falló la publicación de seq=%lu", (unsigned long)s.seq);
        } else {
            ESP_LOGI(TAG, "MQTT pub seq=%lu msg_id=%d", (unsigned long)s.seq, msg_id);
        }
    }
}

// =======================================================================
// WI-FI
// =======================================================================

static void wifi_event_handler(void* arg, esp_event_base_t event_base, int32_t event_id, void* event_data) {
    if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_START) {
        esp_wifi_connect();
    } else if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_DISCONNECTED) {
        wifi_event_sta_disconnected_t *disconn = (wifi_event_sta_disconnected_t *)event_data;
        ESP_LOGW(TAG, "Wi-Fi desconectado (razón %d), reintentando...", disconn->reason);
        esp_wifi_connect();
    } else if (event_base == IP_EVENT && event_id == IP_EVENT_STA_GOT_IP) {
        ip_event_got_ip_t* event = (ip_event_got_ip_t*) event_data;
        ESP_LOGI(TAG, "Conectado a Wi-Fi. Ingresa a: http://" IPSTR, IP2STR(&event->ip_info.ip));
        sntp_start_once();   // Ya hay red: sincroniza la hora (ajusta el RTC)
        mqtt_start_once();   // y conecta con el broker Mosquitto
    }
}

void wifi_init_sta(void) {
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());
    esp_netif_create_default_wifi_sta();
    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));

    esp_event_handler_instance_register(WIFI_EVENT, ESP_EVENT_ANY_ID, &wifi_event_handler, NULL, NULL);
    esp_event_handler_instance_register(IP_EVENT, IP_EVENT_STA_GOT_IP, &wifi_event_handler, NULL, NULL);

    wifi_config_t wifi_config = {
        .sta = {
            .ssid = WIFI_SSID,
            .password = WIFI_PASS,
            .threshold.authmode = WIFI_AUTH_WPA2_PSK,
            .pmf_cfg = {
                .capable = true,
                .required = false,
            },
        },
    };
    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wifi_config));
    ESP_ERROR_CHECK(esp_wifi_start());
}

// =======================================================================
// TAREAS RTOS (Control Maestro, SD, Serial, Motor e Indicadores)
// =======================================================================

#if MOTOR_PULSE_ENABLE
// Genera el tren de pulsos del motor (simula el pedal de la máquina de coser).
// Mientras el proceso pide el motor encendido (g_motor_state = true), el relé de estado
// sólido se activa MOTOR_PULSE_ON_MS al inicio de cada periodo de MOTOR_PULSE_PERIOD_MS
// y el resto del periodo permanece desactivado.
// Al encenderse el motor el primer pulso arranca de inmediato; al apagarse, el pin baja ya.
static void vTaskMotorPulse(void *pv) {
    TickType_t last_wake = xTaskGetTickCount();
    uint32_t phase_ms = 0;          // Posición dentro del periodo actual
    bool prev_enabled = false;

    while (1) {
        // La lectura del estado y la escritura del pin se hacen dentro del mismo mutex
        // para que un "Detener" no pueda ser pisado por un pulso que ya estaba decidido.
        xSemaphoreTake(g_state_mutex, portMAX_DELAY);
        bool enabled = g_motor_state;

        if (!enabled) {
            gpio_set_level(MOTOR_RELAY_PIN, 0);
            phase_ms = 0;
        } else {
            if (!prev_enabled) {
                phase_ms = 0;       // Motor recién encendido: el pulso empieza ya
            }
            gpio_set_level(MOTOR_RELAY_PIN, (phase_ms < MOTOR_PULSE_ON_MS) ? 1 : 0);
            phase_ms = (phase_ms + MOTOR_PULSE_STEP_MS) % MOTOR_PULSE_PERIOD_MS;
        }
        xSemaphoreGive(g_state_mutex);

        prev_enabled = enabled;
        vTaskDelayUntil(&last_wake, pdMS_TO_TICKS(MOTOR_PULSE_STEP_MS));
    }
}
#endif

static void vTaskSensorAndControl(void *pv) {
    vTaskDelay(pdMS_TO_TICKS(1000));
    TickType_t last_wake = xTaskGetTickCount();
    uint8_t loop_counter = 0;   // Cuenta segundos hasta la próxima muestra (TELEMETRY_PERIOD_S)
    int64_t last_dht_ok_us = 0; // Instante de la última lectura válida del DHT11

    while (1) {
        float temp_max = 0.0f;
        uint8_t max_st = 0;

        float hum_dht = 0.0f;
        uint8_t dht_st = 0;

        // 1. Lectura MAX6675
        max6675_read(&temp_max, &max_st);

        // 2. Lectura DHT11
        esp_err_t dht_res = dht11_read_humidity(DHT11_PIN, &hum_dht);
        if (dht_res == ESP_OK) {
            last_dht_ok_us = esp_timer_get_time();
        }
        if (dht_res != ESP_OK) {
            // ESP_ERR_TIMEOUT = el sensor no responde (cableado/pull-up/alimentación)
            // ESP_ERR_INVALID_CRC = responde pero los bits llegan mal (problema de tiempos o ruido)
            static uint32_t dht_fails = 0;
            if ((dht_fails++ % 10) == 0) {
                ESP_LOGW(TAG, "DHT11: lectura fallida (%s), fallos acumulados: %lu",
                         esp_err_to_name(dht_res), (unsigned long)dht_fails);
            }
        }

        // 2b. Si en este ciclo toca registrar una muestra, el timestamp se toma AHORA,
        //     justo después de leer los sensores (no cuando se escribe o se envía).
        bool sample_due = (++loop_counter >= TELEMETRY_PERIOD_S);
        int64_t sample_ts = 0;
        char sample_local[20] = "";
        if (sample_due) {
            get_timestamp(&sample_ts, sample_local, sizeof(sample_local));
        }

        xSemaphoreTake(g_state_mutex, portMAX_DELAY);

        g_max_error = (max_st != 0);
        if (!g_max_error) {
            g_temp_max = temp_max;
        }

        // Se guarda el valor de humedad solo si la lectura es válida para evitar ceros esporádicos
        if (dht_res == ESP_OK) {
            g_humidity_dht = hum_dht;
            g_dht_valid_once = true;
            g_dht_error = false;
            dht_st = 0;
        } else {
            // Mantiene el último valor conocido; solo marca error si nunca hubo una lectura válida
            g_dht_error = !g_dht_valid_once;
            dht_st = 1;
        }

        // Se captura ANTES del control: si el tostado termina en este mismo ciclo,
        // la última muestra (temperatura final) igualmente queda registrada.
        bool     log_active  = (g_roast_state == ROAST_RUNNING);
        uint32_t log_session = g_session_id;

        // 3. Control del proceso de tostado (se ejecuta una vez por segundo)
        if (g_roast_state == ROAST_RUNNING) {
            bool heater = g_heater_state;

            if (g_max_error) {
                // Seguridad: sin lectura de temperatura el calefactor se apaga, el tambor sigue girando
                heater = false;
            } else {
                if (g_temp_max >= g_setpoint) {
                    g_setpoint_reached = true;
                }
                // Histéresis: apaga por encima de consigna+5, enciende por debajo de consigna-5
                if (g_temp_max >= g_setpoint + ROAST_HYSTERESIS_C) {
                    heater = false;
                } else if (g_temp_max <= g_setpoint - ROAST_HYSTERESIS_C) {
                    heater = true;
                }
            }
            set_outputs_locked(true, heater);

            bool count_time = (!ROAST_TIMER_FROM_SETPOINT) || g_setpoint_reached;
            if (count_time && g_remaining_s > 0) {
                g_remaining_s--;
            }
            if (g_remaining_s == 0) {
                set_outputs_locked(false, false);
                g_roast_state = ROAST_DONE;
                ESP_LOGI(TAG, "Tostado finalizado.");
            }
        }

        float current_hum = g_humidity_dht;
        xSemaphoreGive(g_state_mutex);

        // 4. Muestra de telemetría: una sola muestra (mismo seq y ts) para MQTT, SD y serie
        if (sample_due) {
            loop_counter = 0;

            // Humedad: último valor válido del DHT11 (cambia lento); si pasan 30 s sin lectura válida -> null
            bool dht_fresh = (last_dht_ok_us > 0) && ((esp_timer_get_time() - last_dht_ok_us) < DHT_STALE_US);

            telemetry_t s = {
                .seq        = ++g_seq,
                .ts         = sample_ts,
                .temp_c     = temp_max,
                .temp_ok    = (max_st == 0),
                .hum_pct    = current_hum,
                .hum_ok     = dht_fresh,
                .session_id = log_active ? log_session : 0,
            };

            // Todas las colas se envían sin esperar: el muestreo nunca se bloquea
            xQueueSend(xQueueMQTT, &s, 0);

            if (sd_ok && (!SD_LOG_ONLY_WHILE_ROASTING || log_active)) {
                sd_log_entry_t e = {0};
                e.type = LOG_TEMP_SAMPLE;
                e.sample = s;
                xQueueSend(xQueueSD, &e, pdMS_TO_TICKS(50));
            }

            datalog_entry_t d = {0};
            d.timestamp_ms = esp_timer_get_time() / 1000;
            strlcpy(d.datetime, sample_local, sizeof(d.datetime));
            d.temp_max6675 = temp_max;
            d.max_status = max_st;
            d.humidity_dht = current_hum;
            d.dht_status = dht_st;
            xQueueSend(xQueueSerial, &d, pdMS_TO_TICKS(50));

            // Guarda el seq en NVS cada SEQ_NVS_STEP muestras
            if ((s.seq % SEQ_NVS_STEP) == 0) {
                seq_nvs_save(s.seq);
            }
        }

        vTaskDelayUntil(&last_wake, pdMS_TO_TICKS(1000));
    }
}

// Indicadores: proceso activo -> buzzer intermitente (1 s sí / 1 s no) + LED rojo (GPIO 17)
//              proceso detenido (IDLE o DONE) -> LED del GPIO 16
static void vTaskIndicators(void *pv) {
    const uint32_t half_ticks = BUZZER_HALF_PERIOD_MS / INDICATOR_TASK_PERIOD_MS;
    uint32_t tick = 0;

    while (1) {
        xSemaphoreTake(g_state_mutex, portMAX_DELAY);
        bool running = (g_roast_state == ROAST_RUNNING);
        xSemaphoreGive(g_state_mutex);

        if (running) {
            // Alterna cada 1 s: primero suena, luego silencio
            bool buzzer_on = ((tick / half_ticks) % 2) == 0;
            tick++;

            gpio_set_level(BUZZER_PIN, buzzer_on ? 1 : 0);
            gpio_set_level(LED_ACTIVE_PIN, 1);
            gpio_set_level(LED_STOPPED_PIN, 0);
        } else {
            tick = 0;   // Al reiniciar, el ciclo vuelve a empezar sonando
            gpio_set_level(BUZZER_PIN, 0);
            gpio_set_level(LED_ACTIVE_PIN, 0);
            gpio_set_level(LED_STOPPED_PIN, 1);
        }

        vTaskDelay(pdMS_TO_TICKS(INDICATOR_TASK_PERIOD_MS));
    }
}

// Formato CSV del puerto serie (sin cambios)
static void format_csv(const datalog_entry_t *d, char *out, size_t len) {
    snprintf(out, len, "%llu,%s,%.2f,%u,%.1f,%u",
             (unsigned long long)d->timestamp_ms, d->datetime,
             d->temp_max6675, (unsigned)d->max_status,
             d->humidity_dht, (unsigned)d->dht_status);
}

// Escribe en la SD: inicios de sesión -> sesion.csv, muestras -> telem.csv
static void vTaskSDWriter(void *pv) {
    sd_log_entry_t e;
    char line[160];
    uint8_t consec_fail = 0;

    while (1) {
        if (xQueueReceive(xQueueSD, &e, portMAX_DELAY) != pdTRUE) continue;

        if (!sd_ok) {            // La tarjeta se desmontó mientras la muestra esperaba en la cola
            g_sd_lines_fail++;
            continue;
        }

        const char *path;
        if (e.type == LOG_SESSION_START) {
            format_session_csv(&e, line, sizeof(line));
            path = SESSIONS_FILE;
        } else {
            format_sample_csv(&e.sample, line, sizeof(line));
            path = TEMPS_FILE;
        }

        xSemaphoreTake(xSdMutex, portMAX_DELAY);
        bool saved = sd_append_line(path, line);
        int64_t write_us = g_last_sd_write_us;
        xSemaphoreGive(xSdMutex);

        if (saved) {
            consec_fail = 0;
            g_sd_lines_ok++;
            ESP_LOGI(TAG, "SD [%s] %s (escritura: %lld us)", path, line, (long long)write_us);
        } else {
            g_sd_lines_fail++;
            ESP_LOGE(TAG, "SD: NO se pudo guardar en %s: %s", path, line);
            if (++consec_fail >= SD_MAX_CONSEC_FAIL) {
                consec_fail = 0;
                sd_unmount();    // El monitor vuelve a montarla en cuanto responda
            }
        }
    }
}

// Si no hay tarjeta (no estaba al arrancar, se retiró o falló), reintenta montarla sin reiniciar
static void vTaskSdMonitor(void *pv) {
    while (1) {
        vTaskDelay(pdMS_TO_TICKS(SD_REMOUNT_PERIOD_MS));
        if (!sd_ok) {
            ESP_LOGW(TAG, "SD no disponible: reintentando montar...");
            sd_try_mount(NULL);
        }
    }
}

static void vTaskSerial(void *pv) {
    datalog_entry_t d;
    char line[140];
    printf("timestamp_ms,datetime,temp_max6675,estado_max,humedad_dht11,estado_dht\n");
    while (1) {
        if (xQueueReceive(xQueueSerial, &d, portMAX_DELAY) == pdTRUE) {
            format_csv(&d, line, sizeof(line));
            printf("%s\n", line);
        }
    }
}

// =======================================================================
// MAIN
// =======================================================================

void app_main(void) {
    esp_log_level_set(TAG, ESP_LOG_INFO);

    // Zona horaria: con TZ=COT5 mktime()/localtime_r() convierten entre la hora local del RTC
    // (UTC-5) y el epoch UTC que se usa en SD, MQTT y SQLite.
    setenv("TZ", TIMEZONE_POSIX, 1);
    tzset();

    // 1. Init Memoria NVS y Recursos FreeRTOS
    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        ret = nvs_flash_init();
    }
    ESP_ERROR_CHECK(ret);

    g_state_mutex = xSemaphoreCreateMutex();
    xSdMutex      = xSemaphoreCreateMutex();
    xQueueSD      = xQueueCreate(QUEUE_LEN, sizeof(sd_log_entry_t));
    xQueueSerial  = xQueueCreate(QUEUE_LEN, sizeof(datalog_entry_t));
    xQueueMQTT    = xQueueCreate(QUEUE_LEN, sizeof(telemetry_t));

    // 2. Init GPIO Relés (ambos apagados), Indicadores (buzzer/LEDs) y Pin DHT11
    init_relay_gpios();
    init_indicator_gpios();
    gpio_reset_pin(DHT11_PIN);

    // 3. I2C DS3231
    i2c_config_t i2c_bus_cfg = {
        .mode = I2C_MODE_MASTER,
        .sda_io_num = I2C_SDA_PIN,
        .scl_io_num = I2C_SCL_PIN,
        .sda_pullup_en = GPIO_PULLUP_ENABLE,
        .scl_pullup_en = GPIO_PULLUP_ENABLE,
        .master.clk_speed = 100000,
    };
    ESP_ERROR_CHECK(i2c_param_config(I2C_NUM_0, &i2c_bus_cfg));
    ESP_ERROR_CHECK(i2c_driver_install(I2C_NUM_0, I2C_MODE_MASTER, 0, 0, 0));

#if SET_RTC_TIME_ON_BOOT
    struct tm init_time = {
        .tm_year = 2026 - 1900,
        .tm_mon  = 11,
        .tm_mday = 8,
        .tm_hour = 20,
        .tm_min  = 33,
        .tm_sec  = 0,
        .tm_wday = 2
    };
    ds3231_set_time_verified(&init_time);
#endif

    // Diagnóstico del RTC al arrancar
    {
        int64_t e;
        char local[20];
        if (get_timestamp(&e, local, sizeof(local))) {
            ESP_LOGI(TAG, "RTC OK: %s (epoch UTC %lld)", local, (long long)e);
        } else {
            ESP_LOGW(TAG, "RTC sin hora válida (OSF activo, bus sin respuesta o hora fuera de rango). "
                          "Se usará SNTP cuando haya red.");
        }
    }

    // 4. Bus SPI 1: Tarjeta SD (SPI2_HOST)
    spi_bus_config_t sd_bus_cfg = {
        .mosi_io_num = PIN_SD_MOSI,
        .miso_io_num = PIN_SD_MISO,
        .sclk_io_num = PIN_SD_CLK,
        .quadwp_io_num = -1,
        .quadhd_io_num = -1,
        .max_transfer_sz = 4096,
    };
    ESP_ERROR_CHECK(spi_bus_initialize(SPI2_HOST, &sd_bus_cfg, SDSPI_DEFAULT_DMA));

    // 5. Bus SPI 2: MAX6675 (SPI3_HOST)
    spi_bus_config_t max_bus_cfg = {
        .mosi_io_num = -1,
        .miso_io_num = PIN_MAX_MISO,
        .sclk_io_num = PIN_MAX_CLK,
        .quadwp_io_num = -1,
        .quadhd_io_num = -1,
        .max_transfer_sz = 0,
    };
    ESP_ERROR_CHECK(spi_bus_initialize(SPI3_HOST, &max_bus_cfg, SPI_DMA_DISABLED));

    spi_device_interface_config_t max_cfg = {
        .clock_speed_hz = 100 * 1000,
        .mode = 0,
        .spics_io_num = PIN_CS_MAX6675,
        .queue_size = 1,
    };
    ESP_ERROR_CHECK(spi_bus_add_device(SPI3_HOST, &max_cfg, &max6675_dev));

    // 6. Montar Tarjeta SD en SPI2_HOST
    // Pull-ups internos en las líneas de la SD: en modo SPI la tarjeta los necesita y no todos los
    // módulos los traen; con cableado largo o contactos flojos las lecturas/escrituras fallan.
    gpio_set_pull_mode(PIN_SD_MISO, GPIO_PULLUP_ONLY);
    gpio_set_pull_mode(PIN_SD_MOSI, GPIO_PULLUP_ONLY);
    gpio_set_pull_mode(PIN_CS_SD,   GPIO_PULLUP_ONLY);
    vTaskDelay(pdMS_TO_TICKS(250));   // La tarjeta necesita unos ms para estabilizarse tras energizar

    uint32_t sd_last_seq = 0;
    for (int attempt = 1; attempt <= SD_MOUNT_RETRIES && !sd_ok; attempt++) {
        if (!sd_try_mount(&sd_last_seq)) {
            ESP_LOGE(TAG, "SD: intento de montaje %d/%d fallido", attempt, SD_MOUNT_RETRIES);
            vTaskDelay(pdMS_TO_TICKS(500));
        }
    }
    if (!sd_ok) {
        ESP_LOGE(TAG, "No se pudo montar la SD al arrancar. Se seguirá intentando cada %d s sin reiniciar.",
                 SD_REMOUNT_PERIOD_MS / 1000);
    }

    // 6b. Número de muestra: continúa después de un reinicio (nunca se repite un seq)
    {
        uint32_t nvs_seq = seq_nvs_load();
        if (sd_ok) {
            g_seq = (sd_last_seq > nvs_seq) ? sd_last_seq : nvs_seq;
        } else {
            g_seq = nvs_seq ? (nvs_seq + SEQ_NVS_STEP) : 0;   // Sin SD: se salta un margen para no repetir
        }
        ESP_LOGI(TAG, "seq inicial: %lu (NVS=%lu)", (unsigned long)g_seq, (unsigned long)nvs_seq);
    }

    // 7. SNTP (tarea que ajusta el RTC), MQTT (se conecta solo cuando el Wi-Fi obtiene IP),
    //    Wi-Fi y Servidor Web
    xTaskCreate(vTaskTimeSync, "timesync_task", 3072, NULL, 2, &g_timesync_task);
    mqtt_init();
    wifi_init_sta();
    start_webserver();

    // 8. Tareas RTOS
    xTaskCreate(vTaskSensorAndControl, "sensor_control_task", 4096, NULL, 5, NULL);
    xTaskCreate(vTaskSerial, "serial_task", 3072, NULL, 3, NULL);
    xTaskCreate(vTaskIndicators, "indicator_task", 2048, NULL, 2, NULL);
#if MOTOR_PULSE_ENABLE
    // Prioridad 4: por debajo de la tarea de sensores (5) para no interferir con la
    // lectura temporizada del DHT11; un retraso de pocos ms en el flanco del pulso es irrelevante.
    xTaskCreate(vTaskMotorPulse, "motor_pulse_task", 2048, NULL, 4, NULL);
#endif
    // Prioridad 2 (la más baja): publicar por MQTT nunca debe afectar al control ni a la SD
    xTaskCreate(vTaskMQTT, "mqtt_pub_task", 4096, NULL, 2, NULL);
    // Prioridad 3 (por debajo del motor y los sensores): a 400 kHz cada escritura tarda más,
    // y así nunca interfiere con los pulsos del motor ni con la lectura del DHT11.
    // Se crean siempre: si la SD no estaba al arrancar, el monitor la monta cuando aparezca.
    xTaskCreate(vTaskSDWriter, "sd_task", 6144, NULL, 3, NULL);
    xTaskCreate(vTaskSdMonitor, "sd_monitor_task", 6144, NULL, 2, NULL);
}