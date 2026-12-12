"""IoT Sensor Simulator untuk menghasilkan aliran data kualitas udara via MQTT."""

import json
import math
import os
import random
import signal
import sys
import threading
import time
import uuid
import paho.mqtt.client as mqtt

from src.common.config import MQTT_HOST, MQTT_PORT, MQTT_QOS, build_raw_topic
from src.common.mqtt_utils import connect_mqtt_with_retry


def _inject_anomaly(payload: dict, rng: random.Random) -> dict:
    """Suntikkan anomali sintetis untuk menguji modul validasi dan filtering."""
    anomaly_type = rng.choice(["negative_pm25", "extreme_pm25", "bad_humidity", "null_pm25", "spike_pm25"])
    if anomaly_type == "negative_pm25":
        payload["pm25"] = -15.4
    elif anomaly_type == "extreme_pm25":
        payload["pm25"] = 1450.0
    elif anomaly_type == "bad_humidity":
        payload["humidity"] = 135.0
    elif anomaly_type == "null_pm25":
        payload["pm25"] = None
    elif anomaly_type == "spike_pm25":
        # Masih dalam batas fisik, tetapi spike ekstrem untuk menguji filter IQR
        payload["pm25"] = 480.0
    return payload


def _generate_reading(
    sensor_id: str,
    zone_id: str,
    sensor_index: int,
    seq: int,
    rng: random.Random,
    anomaly_rate: float,
) -> dict:
    """Bangkitkan satu sampel data sensor kualitas udara secara deterministik per seed."""
    # Pola gelombang halus agar zona 2 sesekali mengalami episode polusi lebih tinggi
    zone_offset = 18.0 if zone_id == "zone2" else 0.0
    wave = 12.0 * math.sin((seq + sensor_index * 3) * 0.25)

    pm25 = max(4.0, 22.0 + zone_offset + wave + rng.gauss(0.0, 3.0))
    pm10 = max(pm25 + 3.0, pm25 * 1.45 + rng.gauss(0.0, 4.0))
    temp = 29.0 + 2.0 * math.sin(seq * 0.1) + rng.gauss(0.0, 0.4)
    humidity = min(98.0, max(35.0, 68.0 - 3.0 * math.sin(seq * 0.1) + rng.gauss(0.0, 1.5)))

    payload = {
        "msg_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "sensor_id": sensor_id,
        "zone_id": zone_id,
        "seq": seq,
        "ts_created_ns": time.time_ns(),
        "pm25": round(pm25, 2),
        "pm10": round(pm10, 2),
        "temp": round(temp, 2),
        "humidity": round(humidity, 2),
    }

    if rng.random() < anomaly_rate:
        payload = _inject_anomaly(payload, rng)

    return payload


def _sensor_worker(
    client: mqtt.Client,
    zone_id: str,
    sensor_id: str,
    sensor_index: int,
    interval_sec: float,
    anomaly_rate: float,
    seed: int,
    qos: int,
    stop_event: threading.Event,
    stats_lock: threading.Lock,
    stats: dict[str, int],
) -> None:
    """Loop pekerja independen untuk satu sensor virtual."""
    rng = random.Random(seed + sensor_index * 1009)
    topic = build_raw_topic(zone_id, sensor_id)
    seq = 0

    # Sedikit jeda awal agar tidak seluruh thread mengirim di milidetik yang sama persis
    stagger = (sensor_index % 5) * min(0.05, interval_sec / 5.0)
    if stop_event.wait(stagger):
        return

    while not stop_event.is_set():
        seq += 1
        payload = _generate_reading(sensor_id, zone_id, sensor_index, seq, rng, anomaly_rate)
        encoded = json.dumps(payload, separators=(",", ":"))
        info = client.publish(topic, encoded, qos=qos)

        if info.rc == mqtt.MQTT_ERR_SUCCESS:
            with stats_lock:
                stats["published"] += 1
                stats["bytes"] += len(encoded.encode("utf-8"))
        else:
            with stats_lock:
                stats["errors"] += 1

        if stop_event.wait(interval_sec):
            break


def main() -> None:
    zones = [z.strip() for z in os.getenv("ZONES", "zone1,zone2").split(",") if z.strip()]
    sensors_per_zone = int(os.getenv("SENSORS_PER_ZONE", "2"))
    interval_ms = int(os.getenv("PUBLISH_INTERVAL_MS", "500"))
    anomaly_rate = float(os.getenv("ANOMALY_RATE", "0.10"))
    base_seed = int(os.getenv("RANDOM_SEED", "42"))
    duration_sec = float(os.getenv("SIM_DURATION_SECONDS", "0"))
    startup_delay_sec = float(os.getenv("STARTUP_DELAY_SECONDS", "2.0"))

    interval_sec = max(0.01, interval_ms / 1000.0)
    stop_event = threading.Event()

    def handle_signal(_signum, _frame):
        stop_event.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    client = connect_mqtt_with_retry(
        MQTT_HOST,
        MQTT_PORT,
        client_id="aq-sensor-simulator",
        log_prefix="[Simulator]",
    )
    print(
        f"[Simulator] Terhubung ke {MQTT_HOST}:{MQTT_PORT} | zones={zones} | "
        f"sensors_per_zone={sensors_per_zone} | interval={interval_ms}ms | "
        f"anomaly_rate={anomaly_rate} | duration={duration_sec}s",
        flush=True,
    )

    if startup_delay_sec > 0:
        print(f"[Simulator] Menunggu {startup_delay_sec}s agar subscriber siap...", flush=True)
        stop_event.wait(startup_delay_sec)

    stats = {"published": 0, "errors": 0, "bytes": 0}
    stats_lock = threading.Lock()
    threads: list[threading.Thread] = []

    sensor_idx = 0
    for zone_id in zones:
        for _ in range(sensors_per_zone):
            sensor_idx += 1
            sensor_id = f"sensor_{sensor_idx}"
            t = threading.Thread(
                target=_sensor_worker,
                args=(
                    client,
                    zone_id,
                    sensor_id,
                    sensor_idx,
                    interval_sec,
                    anomaly_rate,
                    base_seed,
                    MQTT_QOS,
                    stop_event,
                    stats_lock,
                    stats,
                ),
                daemon=True,
            )
            threads.append(t)
            t.start()

    start_ts = time.monotonic()
    try:
        while not stop_event.is_set():
            if duration_sec > 0 and (time.monotonic() - start_ts) >= duration_sec:
                print(f"[Simulator] Durasi {duration_sec}s tercapai, menghentikan sensor...", flush=True)
                stop_event.set()
                break
            stop_event.wait(1.0)
    finally:
        stop_event.set()
        for t in threads:
            t.join(timeout=2.0)
        time.sleep(0.5)  # Beri waktu Paho mengosongkan antrean QoS 1
        client.loop_stop()
        client.disconnect()
        print(
            f"[Simulator] Selesai | published={stats['published']} | "
            f"errors={stats['errors']} | bytes={stats['bytes']}",
            flush=True,
        )
        sys.exit(0)


if __name__ == "__main__":
    main()
