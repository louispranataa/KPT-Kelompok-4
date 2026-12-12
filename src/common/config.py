"""Konfigurasi bersama, skema topik MQTT, dan ambang batas kualitas udara."""

import os

# Konfigurasi koneksi MQTT
MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_QOS = int(os.getenv("MQTT_QOS", "1"))

# Struktur hirarki topik MQTT
RAW_TOPIC_PREFIX = "airquality/raw"
EDGE_TOPIC_PREFIX = "airquality/edge"

# Field wajib pada payload data mentah sensor
REQUIRED_RAW_FIELDS = (
    "msg_id",
    "sensor_id",
    "zone_id",
    "seq",
    "ts_created_ns",
    "pm25",
    "pm10",
    "temp",
    "humidity",
)

# Batas validasi fisik wajar (min, max)
PHYSICAL_BOUNDS: dict[str, tuple[float, float]] = {
    "pm25": (0.0, 1000.0),      # ug/m3
    "pm10": (0.0, 1500.0),      # ug/m3
    "temp": (-10.0, 60.0),      # Celsius
    "humidity": (0.0, 100.0),   # %
}

# Ambang batas klasifikasi kualitas udara (mengacu pada kategori PM2.5 & PM10)
# Format: (batas_atas, label_kategori)
PM25_THRESHOLDS: list[tuple[float, str]] = [
    (12.0, "Baik"),
    (35.4, "Sedang"),
    (55.4, "Tidak Sehat (Sensitif)"),
    (150.4, "Tidak Sehat"),
    (float("inf"), "Berbahaya"),
]

PM10_THRESHOLDS: list[tuple[float, str]] = [
    (54.0, "Baik"),
    (154.0, "Sedang"),
    (254.0, "Tidak Sehat (Sensitif)"),
    (354.0, "Tidak Sehat"),
    (float("inf"), "Berbahaya"),
]

CATEGORY_SEVERITY = {
    "Baik": 0,
    "Sedang": 1,
    "Tidak Sehat (Sensitif)": 2,
    "Tidak Sehat": 3,
    "Berbahaya": 4,
}

CRITICAL_STATUSES = {"Tidak Sehat", "Berbahaya"}
DATA_LOG_DIR = os.getenv("DATA_LOG_DIR", "/app/data/raw_logs")


def build_raw_topic(zone_id: str, sensor_id: str) -> str:
    """Bangun topik MQTT untuk data mentah sensor."""
    return f"{RAW_TOPIC_PREFIX}/{zone_id}/{sensor_id}"


def build_edge_summary_topic(edge_id: str) -> str:
    """Bangun topik MQTT untuk ringkasan jendela waktu dari Edge Node."""
    return f"{EDGE_TOPIC_PREFIX}/{edge_id}/summary"


def build_edge_alert_topic(edge_id: str) -> str:
    """Bangun topik MQTT untuk peringatan kondisi kritis dari Edge Node."""
    return f"{EDGE_TOPIC_PREFIX}/{edge_id}/alert"
