"""Central Server Dual-Mode (distributed & centralized) untuk pengumpulan hasil dan metrik."""

import argparse
from datetime import datetime, timezone
import json
import os
import signal
import sys
import threading
import time
import numpy as np
import pandas as pd
import psutil

from src.common.config import (
    CATEGORY_SEVERITY,
    CRITICAL_STATUSES,
    DATA_LOG_DIR,
    EDGE_TOPIC_PREFIX,
    MQTT_HOST,
    MQTT_PORT,
    MQTT_QOS,
    RAW_TOPIC_PREFIX,
)
from src.common.mqtt_utils import connect_mqtt_with_retry
from src.common.processor import process_window


class CentralServerWorker:
    """Mengelola penerimaan data, deduplikasi, penggabungan global, dan penyimpanan CSV."""

    def __init__(
        self,
        mode: str,
        experiment_name: str,
        window_seconds: float,
        log_dir: str,
    ) -> None:
        if mode not in ("distributed", "centralized"):
            raise ValueError(f"SERVER_MODE tidak valid: {mode}")

        self.mode = mode
        self.experiment_name = experiment_name
        self.window_seconds = window_seconds
        self.log_dir = log_dir

        self._lock = threading.Lock()
        self._zone_buffers: dict[str, list[dict]] = {}
        self._zone_bytes: dict[str, int] = {}
        self._zone_window_start_ns: dict[str, int] = {}

        self._latest_zone_state: dict[str, dict] = {}
        self._seen_batch_keys: set[str] = set()
        self._batches_per_edge: dict[str, int] = {}
        self.batch_logs: list[dict] = []
        self.alerts_received: int = 0
        self.duplicates_dropped: int = 0

        self._process = psutil.Process()
        self._start_wall_ns = time.time_ns()
        self._baseline_cpu_s = self._get_cpu_seconds()
        self._peak_rss_mb = self._get_rss_mb()

    def _get_cpu_seconds(self) -> float:
        cpu = self._process.cpu_times()
        return cpu.user + cpu.system

    def _get_rss_mb(self) -> float:
        return self._process.memory_info().rss / (1024.0 * 1024.0)

    def _update_global_state(self, summary: dict) -> tuple[str, float | None]:
        """Gabungkan status lintas zona/edge untuk menghasilkan status kualitas udara global."""
        zone_id = summary.get("zone_id", "unknown")
        self._latest_zone_state[zone_id] = summary

        valid_pm25 = [
            float(s["avg_pm25"])
            for s in self._latest_zone_state.values()
            if s.get("avg_pm25") is not None
        ]
        global_avg_pm25 = round(sum(valid_pm25) / len(valid_pm25), 2) if valid_pm25 else None

        worst_status = "NO_VALID_DATA"
        worst_rank = -1
        for state in self._latest_zone_state.values():
            status = state.get("aqi_status", "NO_VALID_DATA")
            rank = CATEGORY_SEVERITY.get(status, -1)
            if rank > worst_rank:
                worst_rank = rank
                worst_status = status

        return worst_status, global_avg_pm25

    def _record_batch(
        self,
        summary: dict,
        edge_node_id: str,
        timestamp_received: str,
        ts_received_ns: int,
        central_msgs_in: int,
        raw_bytes_in: int,
        central_bytes_in: int,
        edge_proc_ms: float,
        central_proc_ms: float,
        ts_central_done_ns: int,
        global_status: str,
        global_avg_pm25: float | None,
    ) -> None:
        """Simpan satu baris metrik jendela ke buffer log di memori."""
        last_raw_ts = summary.get("last_raw_ts_ns") or summary.get("window_end_ns") or ts_central_done_ns
        window_end_ns = summary.get("window_end_ns") or ts_central_done_ns

        last_raw_to_central_ms = round((ts_central_done_ns - last_raw_ts) / 1_000_000.0, 4)
        window_end_to_central_ms = round((ts_central_done_ns - window_end_ns) / 1_000_000.0, 4)

        self._peak_rss_mb = max(self._peak_rss_mb, self._get_rss_mb())

        row = {
            "mode": self.mode,
            "experiment_name": self.experiment_name,
            "batch_id": summary.get("batch_id"),
            "edge_node_id": edge_node_id,
            "processor_id": summary.get("processor_id") or edge_node_id,
            "zone_id": summary.get("zone_id"),
            "timestamp_received": timestamp_received,
            "ts_received_ns": ts_received_ns,
            "raw_count": summary.get("raw_count", 0),
            "valid_count": summary.get("valid_count", 0),
            "dropped_count": summary.get("dropped_count", 0),
            "central_msgs_in": central_msgs_in,
            "raw_bytes_in": raw_bytes_in,
            "central_bytes_in": central_bytes_in,
            "avg_pm25": summary.get("avg_pm25"),
            "avg_pm10": summary.get("avg_pm10"),
            "avg_temp": summary.get("avg_temp"),
            "avg_humidity": summary.get("avg_humidity"),
            "aqi_status": summary.get("aqi_status"),
            "global_aqi_status": global_status,
            "global_avg_pm25": global_avg_pm25,
            "edge_proc_ms": round(edge_proc_ms, 4),
            "central_proc_ms": round(central_proc_ms, 4),
            "last_raw_to_central_ms": last_raw_to_central_ms,
            "window_end_to_central_ms": window_end_to_central_ms,
            "edge_cpu_time_s": summary.get("edge_cpu_time_s", 0.0),
            "ts_central_done_ns": ts_central_done_ns,
        }
        self.batch_logs.append(row)

    @staticmethod
    def _extract_edge_node_id(payload: dict, topic: str) -> str:
        """Identifikasi asal edge_node_id dari payload atau struktur topic MQTT."""
        if isinstance(payload, dict):
            eid = payload.get("edge_id") or payload.get("processor_id")
            if eid:
                return str(eid)
        parts = topic.split("/")
        if len(parts) >= 3:
            return parts[2]
        return "unknown_edge"

    def on_message(self, _client, _userdata, msg) -> None:
        """Tangani pesan MQTT sesuai mode operasi tanpa mengulang pemrosesan edge."""
        ts_received_ns = time.time_ns()
        timestamp_received = datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds")
        payload_bytes = len(msg.payload)

        try:
            payload = json.loads(msg.payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            payload = {}

        if self.mode == "distributed":
            if not isinstance(payload, dict) or not payload:
                return

            edge_node_id = self._extract_edge_node_id(payload, msg.topic)
            if msg.topic.endswith("/alert"):
                with self._lock:
                    self.alerts_received += 1
                print(
                    f"[Central-Dist] ALERT dari edge_node_id={edge_node_id} ({payload.get('zone_id')}): "
                    f"{payload.get('aqi_status')} | avg_pm25={payload.get('avg_pm25')} | "
                    f"rx={timestamp_received}",
                    flush=True,
                )
                return

            batch_id = payload.get("batch_id")
            dedup_key = f"{edge_node_id}:{batch_id}" if batch_id else None

            proc_start_ns = time.perf_counter_ns()
            with self._lock:
                # Pencegahan duplikasi data berdasarkan (edge_node_id, batch_id)
                if dedup_key and dedup_key in self._seen_batch_keys:
                    self.duplicates_dropped += 1
                    print(
                        f"[Central-Dist] DUPLIKAT diabaikan | edge_node_id={edge_node_id} "
                        f"| batch_id={batch_id}",
                        flush=True,
                    )
                    return
                if dedup_key:
                    self._seen_batch_keys.add(dedup_key)

                self._batches_per_edge[edge_node_id] = self._batches_per_edge.get(edge_node_id, 0) + 1
                global_status, global_avg_pm25 = self._update_global_state(payload)
                central_proc_ms = (time.perf_counter_ns() - proc_start_ns) / 1_000_000.0
                ts_done_ns = time.time_ns()

                self._record_batch(
                    summary=payload,
                    edge_node_id=edge_node_id,
                    timestamp_received=timestamp_received,
                    ts_received_ns=ts_received_ns,
                    central_msgs_in=1,
                    raw_bytes_in=int(payload.get("raw_bytes_in", payload_bytes)),
                    central_bytes_in=payload_bytes,
                    edge_proc_ms=float(payload.get("proc_time_ms", 0.0)),
                    central_proc_ms=central_proc_ms,
                    ts_central_done_ns=ts_done_ns,
                    global_status=global_status,
                    global_avg_pm25=global_avg_pm25,
                )
                e2e_ms = self.batch_logs[-1]["window_end_to_central_ms"]

            print(
                f"[Central-Dist] edge_node_id={edge_node_id} zone={payload.get('zone_id')} | "
                f"raw={payload.get('raw_count')} -> 1 msg ({payload_bytes}B/{payload.get('raw_bytes_in')}B) | "
                f"status={payload.get('aqi_status')} | global={global_status} "
                f"(global_pm25={global_avg_pm25}) | rx={timestamp_received} | win_lat={e2e_ms}ms",
                flush=True,
            )
            return

        # Mode centralized: kumpulkan seluruh data mentah per zona ke buffer
        topic_parts = msg.topic.split("/")
        zone_id = payload.get("zone_id") if isinstance(payload, dict) else None
        if not zone_id and len(topic_parts) >= 3:
            zone_id = topic_parts[2]
        zone_id = zone_id or "unknown"

        now_ns = time.time_ns()
        with self._lock:
            if zone_id not in self._zone_buffers:
                self._zone_buffers[zone_id] = []
                self._zone_bytes[zone_id] = 0
                self._zone_window_start_ns[zone_id] = now_ns
            self._zone_buffers[zone_id].append(payload)
            self._zone_bytes[zone_id] += payload_bytes

    def flush_centralized_windows(self) -> None:
        """Pada mode centralized, proses seluruh buffer zona dengan algoritma yang identik."""
        if self.mode != "centralized":
            return

        now_ns = time.time_ns()
        ts_received_str = datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds")
        with self._lock:
            zones_to_process = []
            for zone_id, records in self._zone_buffers.items():
                if records:
                    zones_to_process.append(
                        (
                            zone_id,
                            records,
                            self._zone_bytes[zone_id],
                            self._zone_window_start_ns[zone_id],
                        )
                    )
                    self._zone_buffers[zone_id] = []
                    self._zone_bytes[zone_id] = 0
                self._zone_window_start_ns[zone_id] = now_ns

        for zone_id, records, byte_sum, win_start_ns in zones_to_process:
            t_merge_start = time.perf_counter_ns()
            summary = process_window(
                records=records,
                processor_id="central",
                zone_id=zone_id,
                window_start_ns=win_start_ns,
                window_end_ns=now_ns,
            )
            with self._lock:
                global_status, global_avg_pm25 = self._update_global_state(summary)
                if summary["aqi_status"] in CRITICAL_STATUSES:
                    self.alerts_received += 1
                total_central_ms = (time.perf_counter_ns() - t_merge_start) / 1_000_000.0
                ts_done_ns = time.time_ns()
                self._record_batch(
                    summary=summary,
                    edge_node_id="central",
                    timestamp_received=ts_received_str,
                    ts_received_ns=now_ns,
                    central_msgs_in=summary["raw_count"],
                    raw_bytes_in=byte_sum,
                    central_bytes_in=byte_sum,
                    edge_proc_ms=0.0,
                    central_proc_ms=total_central_ms,
                    ts_central_done_ns=ts_done_ns,
                    global_status=global_status,
                    global_avg_pm25=global_avg_pm25,
                )
                e2e_ms = self.batch_logs[-1]["window_end_to_central_ms"]

            print(
                f"[Central-Cent] {zone_id} | raw={summary['raw_count']} msgs ({byte_sum}B) | "
                f"valid={summary['valid_count']} drop={summary['dropped_count']} | "
                f"status={summary['aqi_status']} | proc={summary['proc_time_ms']}ms | "
                f"win_lat={e2e_ms}ms",
                flush=True,
            )

    def build_run_summary(self) -> dict:
        """Hitung ringkasan metrik tingkat eksperimen & ringkasan pemantauan global."""
        elapsed_s = max(0.001, (time.time_ns() - self._start_wall_ns) / 1_000_000_000.0)
        central_cpu_s = max(0.0, self._get_cpu_seconds() - self._baseline_cpu_s)

        if not self.batch_logs:
            return {
                "mode": self.mode,
                "experiment_name": self.experiment_name,
                "duration_s": round(elapsed_s, 3),
                "total_batches": 0,
                "batches_per_edge": dict(self._batches_per_edge),
                "duplicates_dropped": self.duplicates_dropped,
                "total_raw_msgs": 0,
                "total_central_msgs_in": 0,
                "msg_reduction_pct": 0.0,
                "total_raw_bytes": 0,
                "total_central_bytes_in": 0,
                "byte_reduction_pct": 0.0,
                "avg_edge_proc_ms": 0.0,
                "avg_central_proc_ms": 0.0,
                "avg_last_raw_latency_ms": 0.0,
                "p95_last_raw_latency_ms": 0.0,
                "avg_win_end_latency_ms": 0.0,
                "throughput_raw_msgs_s": 0.0,
                "central_cpu_time_s": round(central_cpu_s, 4),
                "central_cpu_util_pct": round((central_cpu_s / elapsed_s) * 100.0, 2),
                "peak_rss_mb": round(self._peak_rss_mb, 2),
                "alerts_count": self.alerts_received,
            }

        df = pd.DataFrame(self.batch_logs)
        total_raw_msgs = int(df["raw_count"].sum())
        total_central_msgs = int(df["central_msgs_in"].sum())
        total_raw_bytes = int(df["raw_bytes_in"].sum())
        total_central_bytes = int(df["central_bytes_in"].sum())

        msg_red = (
            ((total_raw_msgs - total_central_msgs) / total_raw_msgs) * 100.0
            if total_raw_msgs > 0
            else 0.0
        )
        byte_red = (
            ((total_raw_bytes - total_central_bytes) / total_raw_bytes) * 100.0
            if total_raw_bytes > 0
            else 0.0
        )

        return {
            "mode": self.mode,
            "experiment_name": self.experiment_name,
            "duration_s": round(elapsed_s, 3),
            "total_batches": int(len(df)),
            "batches_per_edge": dict(sorted(self._batches_per_edge.items())),
            "duplicates_dropped": self.duplicates_dropped,
            "total_raw_msgs": total_raw_msgs,
            "total_central_msgs_in": total_central_msgs,
            "msg_reduction_pct": round(msg_red, 2),
            "total_raw_bytes": total_raw_bytes,
            "total_central_bytes_in": total_central_bytes,
            "byte_reduction_pct": round(byte_red, 2),
            "avg_edge_proc_ms": round(float(df["edge_proc_ms"].mean()), 4),
            "avg_central_proc_ms": round(float(df["central_proc_ms"].mean()), 4),
            "avg_last_raw_latency_ms": round(float(df["last_raw_to_central_ms"].mean()), 4),
            "p95_last_raw_latency_ms": round(
                float(np.percentile(df["last_raw_to_central_ms"], 95)), 4
            ),
            "avg_win_end_latency_ms": round(float(df["window_end_to_central_ms"].mean()), 4),
            "throughput_raw_msgs_s": round(total_raw_msgs / elapsed_s, 2),
            "central_cpu_time_s": round(central_cpu_s, 4),
            "central_cpu_util_pct": round((central_cpu_s / elapsed_s) * 100.0, 2),
            "peak_rss_mb": round(self._peak_rss_mb, 2),
            "alerts_count": self.alerts_received,
        }

    def format_monitoring_report(self) -> str:
        """Susun ringkasan hasil pemantauan lintas edge/zona yang mudah dibaca."""
        summary = self.build_run_summary()
        zone_lines = []
        for zone_id, state in sorted(self._latest_zone_state.items()):
            zone_lines.append(
                f"  - {zone_id} (asal={state.get('edge_id') or state.get('processor_id')}): "
                f"avg_pm25={state.get('avg_pm25')} | avg_pm10={state.get('avg_pm10')} | "
                f"status={state.get('aqi_status')}"
            )
        zones_text = "\n".join(zone_lines) if zone_lines else "  - Belum ada data zona"
        return (
            f"\n=== RINGKASAN PEMANTAUAN CENTRAL SERVER ({self.mode.upper()}) ===\n"
            f"Eksperimen       : {self.experiment_name}\n"
            f"Batch per Edge   : {summary['batches_per_edge']}\n"
            f"Total Batch      : {summary['total_batches']} | Duplikat Ditolak: {summary['duplicates_dropped']}\n"
            f"Data Teragregasi : {summary['total_raw_msgs']} raw -> {summary['total_central_msgs_in']} "
            f"pesan masuk (Reduksi {summary['msg_reduction_pct']}%)\n"
            f"Total Alert      : {summary['alerts_count']}\n"
            f"Status Terakhir per Zona:\n{zones_text}"
        )

    def save_logs(self) -> tuple[str, str]:
        """Simpan log batch dan ringkasan eksperimen ke file CSV menggunakan Pandas."""
        os.makedirs(self.log_dir, exist_ok=True)
        batches_path = os.path.join(self.log_dir, f"{self.experiment_name}_batches.csv")
        summary_path = os.path.join(self.log_dir, f"{self.experiment_name}_summary.csv")

        with self._lock:
            batches_copy = list(self.batch_logs)
        run_summary = self.build_run_summary()
        # Simpan batches_per_edge sebagai JSON string agar rapi dalam satu kolom CSV
        summary_for_csv = dict(run_summary)
        summary_for_csv["batches_per_edge"] = json.dumps(run_summary["batches_per_edge"])

        pd.DataFrame(batches_copy).to_csv(batches_path, index=False)
        pd.DataFrame([summary_for_csv]).to_csv(summary_path, index=False)
        return batches_path, summary_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Central Server Dual-Mode (Distributed & Centralized)")
    parser.add_argument(
        "--mode",
        default=os.getenv("SERVER_MODE", "distributed"),
        choices=["distributed", "centralized"],
        help="Mode operasi Central Server",
    )
    parser.add_argument(
        "--experiment",
        default=os.getenv("EXPERIMENT_NAME", ""),
        help="Nama eksperimen / prefix file CSV",
    )
    parser.add_argument("--host", default=MQTT_HOST, help="Host MQTT Broker")
    parser.add_argument("--port", type=int, default=MQTT_PORT, help="Port MQTT Broker")
    parser.add_argument("--qos", type=int, default=MQTT_QOS, choices=[0, 1, 2], help="MQTT QoS")
    parser.add_argument(
        "--window",
        type=float,
        default=float(os.getenv("WINDOW_SECONDS", "5.0")),
        help="Durasi window (mode centralized)",
    )
    parser.add_argument(
        "--log-dir",
        default=os.getenv("DATA_LOG_DIR", DATA_LOG_DIR),
        help="Direktori penyimpanan CSV",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=float(os.getenv("CENTRAL_DURATION_SECONDS", "0")),
        help="Durasi berjalan dalam detik (0 = berjalan terus hingga SIGINT/SIGTERM)",
    )
    args = parser.parse_args()

    mode = args.mode.strip().lower()
    experiment_name = args.experiment.strip() or f"{mode}_default"

    stop_event = threading.Event()

    def handle_signal(_signum, _frame):
        stop_event.set()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    worker = CentralServerWorker(
        mode=mode,
        experiment_name=experiment_name,
        window_seconds=args.window,
        log_dir=args.log_dir,
    )

    if mode == "distributed":
        topics = [
            (f"{EDGE_TOPIC_PREFIX}/+/summary", args.qos),
            (f"{EDGE_TOPIC_PREFIX}/+/alert", args.qos),
        ]
    else:
        topics = [(f"{RAW_TOPIC_PREFIX}/#", args.qos)]

    client = connect_mqtt_with_retry(
        host=args.host,
        port=args.port,
        client_id=f"aq-central-{mode}",
        subscribe_topics=topics,
        on_message=worker.on_message,
        log_prefix=f"[Central-{mode}]",
    )

    # Reset baseline CPU setelah handshake koneksi agar pengukuran fokus pada beban pemrosesan
    worker._baseline_cpu_s = worker._get_cpu_seconds()
    worker._start_wall_ns = time.time_ns()

    print(
        f"[Central-{mode}] Aktif | experiment={experiment_name} | "
        f"subscribe={[t[0] for t in topics]} | log_dir={args.log_dir}",
        flush=True,
    )

    tick = 0
    start_ts = time.monotonic()
    try:
        while not stop_event.is_set():
            if args.duration > 0 and (time.monotonic() - start_ts) >= args.duration:
                break
            wait_sec = args.window if mode == "centralized" else 2.0
            if args.duration > 0:
                remaining = args.duration - (time.monotonic() - start_ts)
                if remaining <= 0:
                    break
                wait_sec = min(wait_sec, remaining)
            if stop_event.wait(wait_sec):
                break
            if mode == "centralized":
                worker.flush_centralized_windows()
            tick += 1
            if tick % 3 == 0 and worker.batch_logs:
                worker.save_logs()
    finally:
        worker.flush_centralized_windows()
        batches_path, summary_path = worker.save_logs()
        print(worker.format_monitoring_report(), flush=True)
        print(f"File CSV tersimpan: {batches_path} & {summary_path}", flush=True)
        client.loop_stop()
        client.disconnect()
        sys.exit(0)


if __name__ == "__main__":
    main()
