"""Distributed Edge Node untuk pemrosesan data sensor kualitas udara secara independen."""

import argparse
import json
import os
import signal
import sys
import threading
import time
import psutil

from src.common.config import (
    CRITICAL_STATUSES,
    MQTT_HOST,
    MQTT_PORT,
    MQTT_QOS,
    RAW_TOPIC_PREFIX,
    build_edge_alert_topic,
    build_edge_summary_topic,
    build_raw_topic,
)
from src.common.mqtt_utils import connect_mqtt_with_retry
from src.common.processor import process_window


class EdgeNodeWorker:
    """Mengelola buffer jendela waktu dan pemrosesan paralel independen untuk satu Edge Node."""

    def __init__(
        self,
        edge_id: str,
        zone_id: str,
        window_seconds: float,
        qos: int,
        assigned_sensors: list[str] | None = None,
    ) -> None:
        self.edge_id = edge_id
        self.zone_id = zone_id
        self.window_seconds = window_seconds
        self.qos = qos
        self.assigned_sensors = [s.strip() for s in (assigned_sensors or []) if s.strip()]

        self.summary_topic = build_edge_summary_topic(edge_id)
        self.alert_topic = build_edge_alert_topic(edge_id)
        if self.assigned_sensors:
            self.sub_topics = [(build_raw_topic(zone_id, sid), qos) for sid in self.assigned_sensors]
        else:
            self.sub_topics = [(f"{RAW_TOPIC_PREFIX}/{zone_id}/#", qos)]
        self.sub_topic = self.sub_topics[0][0]

        self._lock = threading.Lock()
        self._buffer: list[dict] = []
        self._buffer_bytes = 0
        self._window_start_ns = time.time_ns()

        self._process = psutil.Process()
        self.pid = os.getpid()
        self.total_raw_in = 0
        self.total_windows_sent = 0
        self.total_alerts_sent = 0
        self.client = None

    def on_message(self, _client, _userdata, msg) -> None:
        """Terima pesan mentah dari sensor tanggung jawab node ini dan masukkan ke buffer."""
        raw_bytes = len(msg.payload)
        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            # Tandai sebagai dict kosong agar terhitung sebagai invalid pada process_window
            payload = {}

        if self.assigned_sensors and isinstance(payload, dict) and payload:
            sid = payload.get("sensor_id")
            if sid not in self.assigned_sensors:
                return

        with self._lock:
            self._buffer.append(payload)
            self._buffer_bytes += raw_bytes
            self.total_raw_in += 1

    def flush_window(self) -> None:
        """Tukar buffer secara atomik, proses jendela saat ini, dan kirim ringkasan ke Central."""
        now_ns = time.time_ns()
        with self._lock:
            if not self._buffer:
                self._window_start_ns = now_ns
                return
            records = self._buffer
            byte_sum = self._buffer_bytes
            win_start_ns = self._window_start_ns
            self._buffer = []
            self._buffer_bytes = 0
            self._window_start_ns = now_ns

        summary = process_window(
            records=records,
            processor_id=self.edge_id,
            zone_id=self.zone_id,
            window_start_ns=win_start_ns,
            window_end_ns=now_ns,
        )
        cpu_times = self._process.cpu_times()
        summary["edge_id"] = self.edge_id
        summary["node_pid"] = self.pid
        summary["assigned_sensors"] = self.assigned_sensors
        summary["raw_bytes_in"] = byte_sum
        summary["edge_cpu_time_s"] = round(cpu_times.user + cpu_times.system, 6)
        summary["ts_edge_sent_ns"] = time.time_ns()

        encoded = json.dumps(summary, separators=(",", ":"))
        if self.client is not None:
            self.client.publish(self.summary_topic, encoded, qos=self.qos)
            self.total_windows_sent += 1

            if summary["aqi_status"] in CRITICAL_STATUSES:
                alert_payload = {
                    "edge_id": self.edge_id,
                    "zone_id": self.zone_id,
                    "batch_id": summary["batch_id"],
                    "aqi_status": summary["aqi_status"],
                    "avg_pm25": summary["avg_pm25"],
                    "max_pm25": summary["max_pm25"],
                    "timestamp_processed": summary["timestamp_processed"],
                    "ts_alert_ns": time.time_ns(),
                }
                self.client.publish(
                    self.alert_topic,
                    json.dumps(alert_payload, separators=(",", ":")),
                    qos=self.qos,
                )
                self.total_alerts_sent += 1

        print(
            f"[{self.edge_id} | pid={self.pid}] zone={self.zone_id} sensors={summary['sensors_seen']} | "
            f"raw={summary['raw_count']} valid={summary['valid_count']} drop={summary['dropped_count']} | "
            f"avg_pm25={summary['avg_pm25']} avg_pm10={summary['avg_pm10']} | "
            f"status={summary['aqi_status']} | proc={summary['proc_time_ms']}ms | "
            f"ts={summary['timestamp_processed']} | bytes_in={byte_sum} -> out={len(encoded)}",
            flush=True,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Distributed Edge Node untuk pemrosesan kualitas udara")
    parser.add_argument("--edge-id", default=os.getenv("EDGE_ID", "edge1"), help="ID unik Edge Node")
    parser.add_argument("--zone-id", default=os.getenv("ZONE_ID", "zone1"), help="Zona tanggung jawab")
    parser.add_argument(
        "--sensors",
        nargs="*",
        default=None,
        help="Daftar sensor dipisah koma atau spasi (mis. 'SENSOR_01,SENSOR_02')",
    )
    parser.add_argument("--host", default=MQTT_HOST, help="Host MQTT Broker")
    parser.add_argument("--port", type=int, default=MQTT_PORT, help="Port MQTT Broker")
    parser.add_argument("--qos", type=int, default=MQTT_QOS, choices=[0, 1, 2], help="MQTT QoS")
    parser.add_argument(
        "--window",
        type=float,
        default=float(os.getenv("WINDOW_SECONDS", "5.0")),
        help="Durasi tumbling window (detik)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=float(os.getenv("EDGE_DURATION_SECONDS", "0")),
        help="Durasi berjalan dalam detik (0 = berjalan terus)",
    )
    args = parser.parse_args()

    raw_sensors = args.sensors if args.sensors is not None else [os.getenv("ASSIGNED_SENSORS", "")]
    assigned_sensors = [s.strip() for item in raw_sensors for s in item.split(",") if s.strip()]
    stop_event = threading.Event()

    def handle_signal(_signum, _frame):
        stop_event.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    worker = EdgeNodeWorker(
        edge_id=args.edge_id,
        zone_id=args.zone_id,
        window_seconds=args.window,
        qos=args.qos,
        assigned_sensors=assigned_sensors,
    )
    client = connect_mqtt_with_retry(
        host=args.host,
        port=args.port,
        client_id=f"aq-{args.edge_id}",
        subscribe_topics=worker.sub_topics,
        on_message=worker.on_message,
        log_prefix=f"[{args.edge_id}]",
    )
    worker.client = client
    print(
        f"[{args.edge_id} | pid={worker.pid}] Aktif | subscribe={[t[0] for t in worker.sub_topics]} "
        f"-> publish='{worker.summary_topic}' | window={args.window}s",
        flush=True,
    )

    start_ts = time.monotonic()
    try:
        while not stop_event.is_set():
            if args.duration > 0 and (time.monotonic() - start_ts) >= args.duration:
                break
            wait_time = args.window
            if args.duration > 0:
                remaining = args.duration - (time.monotonic() - start_ts)
                if remaining <= 0:
                    break
                wait_time = min(args.window, remaining)
            if stop_event.wait(wait_time):
                break
            worker.flush_window()
    finally:
        # Flush sisa data saat shutdown agar tidak ada jendela yang tertinggal
        worker.flush_window()
        time.sleep(0.3)
        client.loop_stop()
        client.disconnect()
        cpu_times = psutil.Process().cpu_times()
        print(
            f"[{args.edge_id} | pid={worker.pid}] Selesai | raw_in={worker.total_raw_in} | "
            f"windows_sent={worker.total_windows_sent} | alerts={worker.total_alerts_sent} | "
            f"cpu_time={round(cpu_times.user + cpu_times.system, 4)}s",
            flush=True,
        )
        sys.exit(0)


if __name__ == "__main__":
    main()
