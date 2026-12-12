"""Simulator Sensor Kualitas Udara (Tahap 2: Generasi Data, Validasi, JSON, & Logging tanpa MQTT)."""

import argparse
from datetime import datetime, timezone
import json
import logging
import math
import os
import random
import time

from src.common.config import build_raw_topic
from src.common.mqtt_utils import connect_mqtt_with_retry
from src.common.processor import classify_air_quality

# Rentang simulasi realistis untuk data kualitas udara perkotaan/industri ringan
SIMULATION_BOUNDS: dict[str, tuple[float, float]] = {
    "pm25": (0.0, 500.0),         # ug/m3
    "pm10": (0.0, 600.0),         # ug/m3
    "temperature": (15.0, 45.0),  # Celsius
    "humidity": (20.0, 95.0),     # %
}

REQUIRED_FIELDS = (
    "sensor_id",
    "zone_id",
    "seq",
    "timestamp",
    "ts_created_ns",
    "pm25",
    "pm10",
    "temperature",
    "humidity",
)

# Profil 4 sensor agar variasi kondisi kualitas udara (Baik -> Berbahaya) muncul alami
SENSOR_PROFILES: list[dict[str, object]] = [
    {"sensor_id": "SENSOR_01", "zone_id": "zone1", "base_pm25": 7.5, "amp_pm25": 3.5, "phase": 0.0},
    {"sensor_id": "SENSOR_02", "zone_id": "zone1", "base_pm25": 24.0, "amp_pm25": 8.0, "phase": 1.2},
    {"sensor_id": "SENSOR_03", "zone_id": "zone2", "base_pm25": 60.0, "amp_pm25": 22.0, "phase": 2.4},
    {"sensor_id": "SENSOR_04", "zone_id": "zone2", "base_pm25": 145.0, "amp_pm25": 35.0, "phase": 0.8},
]


def setup_logger(log_file: str) -> logging.Logger:
    """Konfigurasi logger ke terminal (stdout) dan file log."""
    log_dir = os.path.dirname(log_file)
    if log_dir:
        os.makedirs(log_dir, exist_ok=True)

    logger = logging.getLogger("iot_sensor_simulator")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)

    file_handler = logging.FileHandler(log_file, mode="w", encoding="utf-8")
    file_handler.setFormatter(formatter)

    logger.addHandler(stream_handler)
    logger.addHandler(file_handler)
    return logger


def _clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def generate_sensor_reading(profile: dict[str, object], seq: int, rng: random.Random) -> dict:
    """Bangkitkan satu payload data sensor yang realistis dalam rentang simulasi."""
    base_pm25 = float(profile["base_pm25"])
    amp_pm25 = float(profile["amp_pm25"])
    phase = float(profile["phase"])

    wave = math.sin(seq * 0.7 + phase)
    pm25 = _clamp(
        base_pm25 + amp_pm25 * wave + rng.gauss(0.0, 2.5),
        *SIMULATION_BOUNDS["pm25"],
    )
    pm10 = _clamp(
        max(pm25 + 4.0, pm25 * 1.45 + rng.gauss(0.0, 4.0)),
        *SIMULATION_BOUNDS["pm10"],
    )
    temperature = _clamp(
        28.5 + 3.5 * math.sin(seq * 0.3 + phase) + rng.gauss(0.0, 0.4),
        *SIMULATION_BOUNDS["temperature"],
    )
    humidity = _clamp(
        68.0 - 7.0 * math.sin(seq * 0.3 + phase) + rng.gauss(0.0, 1.5),
        *SIMULATION_BOUNDS["humidity"],
    )

    now_dt = datetime.now(timezone.utc).astimezone()
    return {
        "sensor_id": str(profile["sensor_id"]),
        "zone_id": str(profile["zone_id"]),
        "seq": seq,
        "timestamp": now_dt.isoformat(timespec="milliseconds"),
        "ts_created_ns": time.time_ns(),
        "pm25": round(pm25, 2),
        "pm10": round(pm10, 2),
        "temperature": round(temperature, 2),
        "humidity": round(humidity, 2),
    }


def validate_sensor_payload(payload: dict) -> tuple[bool, str | None]:
    """Validasi struktur field, tipe numerik, konsistensi PM10 >= PM2.5, dan rentang simulasi."""
    if not isinstance(payload, dict):
        return False, "Payload harus berupa dictionary"

    for field in REQUIRED_FIELDS:
        if field not in payload or payload[field] is None:
            return False, f"Field wajib tidak lengkap: {field}"

    for metric, (low, high) in SIMULATION_BOUNDS.items():
        val = payload[metric]
        if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(float(val)):
            return False, f"Nilai non-numerik pada {metric}: {val}"
        if float(val) < low or float(val) > high:
            return False, f"Nilai {metric}={val} di luar rentang [{low}, {high}]"

    if float(payload["pm10"]) < float(payload["pm25"]):
        return False, f"Inkonsistensi fisik: pm10 ({payload['pm10']}) < pm25 ({payload['pm25']})"

    return True, None


def run_simulation(
    interval_sec: float,
    cycles: int,
    seed: int,
    log_file: str,
    enable_mqtt: bool = False,
    mqtt_host: str = "localhost",
    mqtt_port: int = 1883,
    mqtt_qos: int = 1,
) -> dict[str, int]:
    """Jalankan loop simulasi berkala untuk SENSOR_01 s.d. SENSOR_04 (opsional publish MQTT)."""
    logger = setup_logger(log_file)
    rngs = {
        str(p["sensor_id"]): random.Random(seed + idx * 101)
        for idx, p in enumerate(SENSOR_PROFILES, start=1)
    }

    mqtt_client = None
    if enable_mqtt:
        mqtt_client = connect_mqtt_with_retry(
            host=mqtt_host,
            port=mqtt_port,
            client_id="aq-sensor-simulator-v2",
            log_prefix="[Simulator-MQTT]",
        )
        logger.info(f"Terhubung ke MQTT Broker di {mqtt_host}:{mqtt_port} (QoS={mqtt_qos})")

    category_counts: dict[str, int] = {}
    total_generated = 0
    total_valid = 0
    total_invalid = 0
    total_published = 0

    mode_label = f"MQTT -> {mqtt_host}:{mqtt_port}" if enable_mqtt else "tanpa MQTT"
    logger.info(
        f"Memulai IoT Sensor Simulator ({mode_label}) | sensors=SENSOR_01..SENSOR_04 | "
        f"interval={interval_sec}s | cycles={'tak terbatas' if cycles == 0 else cycles}"
    )

    seq = 0
    try:
        while cycles == 0 or seq < cycles:
            seq += 1
            for profile in SENSOR_PROFILES:
                sid = str(profile["sensor_id"])
                zone_id = str(profile["zone_id"])
                payload = generate_sensor_reading(profile, seq=seq, rng=rngs[sid])
                json_payload = json.dumps(payload, ensure_ascii=False)
                total_generated += 1

                is_valid, err = validate_sensor_payload(payload)
                if not is_valid:
                    total_invalid += 1
                    logger.error(f"[{sid}] Data TIDAK VALID ({err}) | payload={json_payload}")
                    continue

                total_valid += 1
                category = classify_air_quality(payload["pm25"], payload["pm10"])
                category_counts[category] = category_counts.get(category, 0) + 1

                topic_info = ""
                if mqtt_client is not None:
                    topic = build_raw_topic(zone_id, sid)
                    pub_info = mqtt_client.publish(topic, json_payload, qos=mqtt_qos)
                    if pub_info.rc == 0:
                        total_published += 1
                        topic_info = f" | mqtt_topic={topic}"
                    else:
                        logger.error(f"[{sid}] Gagal publish ke {topic} (rc={pub_info.rc})")

                log_msg = f"[{sid}] VALID | kategori={category}{topic_info} | payload={json_payload}"
                if category in ("Tidak Sehat", "Berbahaya"):
                    logger.warning(log_msg)
                else:
                    logger.info(log_msg)

            if cycles == 0 or seq < cycles:
                time.sleep(interval_sec)
    except KeyboardInterrupt:
        logger.info("Simulasi dihentikan oleh pengguna (KeyboardInterrupt).")
    finally:
        if mqtt_client is not None:
            time.sleep(0.3)
            mqtt_client.loop_stop()
            mqtt_client.disconnect()
        logger.info(
            f"Ringkasan Simulasi | total={total_generated} | valid={total_valid} | "
            f"invalid={total_invalid} | published_mqtt={total_published} | "
            f"distribusi_kategori={category_counts} | log_file={log_file}"
        )
        for handler in list(logger.handlers):
            handler.close()
            logger.removeHandler(handler)
    return {
        "total": total_generated,
        "valid": total_valid,
        "invalid": total_invalid,
        "published": total_published,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Simulasi 4 sensor kualitas udara (SENSOR_01..SENSOR_04) dengan opsi MQTT"
    )
    parser.add_argument("--interval", type=float, default=1.0, help="Interval antar siklus (detik)")
    parser.add_argument("--cycles", type=int, default=5, help="Jumlah siklus (0 = terus berjalan)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed untuk reprodusibilitas")
    parser.add_argument(
        "--log-file",
        default="data/raw_logs/sensor_simulator_local.log",
        help="Lokasi file log output",
    )
    parser.add_argument("--mqtt", action="store_true", help="Aktifkan pengiriman data ke MQTT Broker")
    parser.add_argument("--mqtt-host", default="localhost", help="Alamat MQTT Broker")
    parser.add_argument("--mqtt-port", type=int, default=1883, help="Port MQTT Broker")
    parser.add_argument("--qos", type=int, default=1, choices=[0, 1, 2], help="MQTT QoS level")
    args = parser.parse_args()
    run_simulation(
        interval_sec=max(0.05, args.interval),
        cycles=max(0, args.cycles),
        seed=args.seed,
        log_file=args.log_file,
        enable_mqtt=args.mqtt,
        mqtt_host=args.mqtt_host,
        mqtt_port=args.mqtt_port,
        mqtt_qos=args.qos,
    )


if __name__ == "__main__":
    main()
