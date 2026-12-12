"""Skrip pengujian dasar Publish-Subscribe MQTT untuk topik SENSOR_01..SENSOR_04."""

import argparse
import json
import threading
import time
import paho.mqtt.client as mqtt

from src.common.config import RAW_TOPIC_PREFIX, build_raw_topic
from src.common.mqtt_utils import connect_mqtt_with_retry


def run_pubsub_smoke_test(host: str, port: int, qos: int) -> bool:
    """Jalankan subscriber wildcard dan publisher uji untuk memastikan pesan lewat broker."""
    received: dict[str, dict] = {}
    lock = threading.Lock()
    all_received = threading.Event()

    test_sensors = [
        ("zone1", "SENSOR_01"),
        ("zone1", "SENSOR_02"),
        ("zone2", "SENSOR_03"),
        ("zone2", "SENSOR_04"),
    ]

    def on_message(_client, _userdata, msg):
        try:
            data = json.loads(msg.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return
        sid = data.get("sensor_id")
        if sid in {s[1] for s in test_sensors}:
            with lock:
                received[sid] = data
                print(f"[Subscriber] Diterima topic={msg.topic} | payload={data}", flush=True)
                if len(received) == len(test_sensors):
                    all_received.set()

    sub_client = connect_mqtt_with_retry(
        host=host,
        port=port,
        client_id="aq-pubsub-test-sub",
        subscribe_topics=[(f"{RAW_TOPIC_PREFIX}/#", qos)],
        on_message=on_message,
        log_prefix="[SubTest]",
    )
    pub_client = connect_mqtt_with_retry(
        host=host,
        port=port,
        client_id="aq-pubsub-test-pub",
        log_prefix="[PubTest]",
    )

    time.sleep(0.5)
    try:
        for idx, (zone_id, sensor_id) in enumerate(test_sensors, start=1):
            topic = build_raw_topic(zone_id, sensor_id)
            payload = {
                "sensor_id": sensor_id,
                "zone_id": zone_id,
                "seq": 1,
                "timestamp": "2026-12-11T00:00:00.000+07:00",
                "pm25": 15.0 * idx,
                "pm10": 25.0 * idx,
                "temperature": 29.5,
                "humidity": 65.0,
            }
            pub_client.publish(topic, json.dumps(payload), qos=qos)
            print(f"[Publisher ] Terkirim topic={topic}", flush=True)

        ok = all_received.wait(timeout=5.0)
        print(f"\n[PubSubTest] Hasil={ok} | sensor_diterima={sorted(received.keys())}", flush=True)
        return ok
    finally:
        pub_client.loop_stop()
        pub_client.disconnect()
        sub_client.loop_stop()
        sub_client.disconnect()


def main() -> None:
    parser = argparse.ArgumentParser(description="Uji smoke test Publisher & Subscriber MQTT")
    parser.add_argument("--host", default="localhost", help="Host MQTT Broker")
    parser.add_argument("--port", type=int, default=1883, help="Port MQTT Broker")
    parser.add_argument("--qos", type=int, default=1, help="QoS level")
    args = parser.parse_args()
    success = run_pubsub_smoke_test(args.host, args.port, args.qos)
    raise SystemExit(0 if success else 1)


if __name__ == "__main__":
    main()
