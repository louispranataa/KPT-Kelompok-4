"""MQTT Subscriber untuk memverifikasi penerimaan payload JSON dari SENSOR_01..SENSOR_04."""

import argparse
import json
import signal
import threading
import time

from src.common.config import RAW_TOPIC_PREFIX
from src.common.mqtt_utils import connect_mqtt_with_retry


def run_subscriber(host: str, port: int, topic: str, qos: int, duration_sec: float) -> dict[str, int]:
    """Subscribe ke topik sensor dan catat jumlah pesan JSON yang diterima per sensor."""
    counts: dict[str, int] = {}
    lock = threading.Lock()
    stop_event = threading.Event()

    def handle_signal(_signum, _frame):
        stop_event.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    def on_message(_client, _userdata, msg):
        raw_text = msg.payload.decode("utf-8", errors="replace")
        try:
            data = json.loads(raw_text)
        except json.JSONDecodeError:
            print(f"[Subscriber] Payload bukan JSON valid di {msg.topic}: {raw_text}", flush=True)
            return

        sid = str(data.get("sensor_id", "UNKNOWN"))
        with lock:
            counts[sid] = counts.get(sid, 0) + 1
        print(
            f"[Subscriber] topic={msg.topic} | sensor_id={sid} | "
            f"pm25={data.get('pm25')} | pm10={data.get('pm10')} | "
            f"temp={data.get('temperature', data.get('temp'))} | hum={data.get('humidity')}",
            flush=True,
        )

    client = connect_mqtt_with_retry(
        host=host,
        port=port,
        client_id="aq-stage3-subscriber",
        subscribe_topics=[(topic, qos)],
        on_message=on_message,
        log_prefix="[Subscriber]",
    )
    print(f"[Subscriber] Mendengarkan topic='{topic}' di {host}:{port} (QoS={qos})...", flush=True)

    start = time.monotonic()
    try:
        while not stop_event.is_set():
            if duration_sec > 0 and (time.monotonic() - start) >= duration_sec:
                break
            stop_event.wait(0.5)
    finally:
        client.loop_stop()
        client.disconnect()
        total = sum(counts.values())
        print(
            f"[Subscriber] Ringkasan diterima | total_pesan={total} | per_sensor={dict(sorted(counts.items()))}",
            flush=True,
        )
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="MQTT Subscriber verifikasi sensor kualitas udara")
    parser.add_argument("--host", default="localhost", help="Host MQTT Broker")
    parser.add_argument("--port", type=int, default=1883, help="Port MQTT Broker")
    parser.add_argument("--topic", default=f"{RAW_TOPIC_PREFIX}/#", help="Topic wildcard MQTT")
    parser.add_argument("--qos", type=int, default=1, help="QoS level")
    parser.add_argument("--duration", type=float, default=10.0, help="Durasi mendengarkan (detik, 0 = terus)")
    args = parser.parse_args()
    run_subscriber(args.host, args.port, args.topic, args.qos, args.duration)


if __name__ == "__main__":
    main()
