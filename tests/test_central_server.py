"""Unit test untuk CentralServerWorker pada mode distributed dan centralized."""

import json
import os
import tempfile
import time
import unittest
from types import SimpleNamespace

from src.central.central_server import CentralServerWorker


class TestCentralServerWorker(unittest.TestCase):
    def test_distributed_mode_records_summary_and_saves_csv(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            worker = CentralServerWorker(
                mode="distributed",
                experiment_name="dist_unit",
                window_seconds=5.0,
                log_dir=tmpdir,
            )
            now_ns = time.time_ns()
            summary_payload = json.dumps({
                "batch_id": "b-1",
                "processor_id": "edge1",
                "zone_id": "zone1",
                "window_start_ns": now_ns - 5_000_000_000,
                "window_end_ns": now_ns - 10_000_000,
                "first_raw_ts_ns": now_ns - 4_500_000_000,
                "last_raw_ts_ns": now_ns - 20_000_000,
                "raw_count": 20,
                "valid_count": 18,
                "dropped_count": 2,
                "avg_pm25": 24.5,
                "avg_pm10": 38.0,
                "avg_temp": 29.5,
                "avg_humidity": 66.0,
                "aqi_status": "Sedang",
                "proc_time_ms": 0.9,
                "raw_bytes_in": 3800,
                "edge_cpu_time_s": 1.2,
            }).encode("utf-8")

            worker.on_message(
                None,
                None,
                SimpleNamespace(topic="airquality/edge/edge1/summary", payload=summary_payload),
            )
            # Kirim ulang payload identik (simulasi duplikasi QoS 1) -> harus ditolak
            worker.on_message(
                None,
                None,
                SimpleNamespace(topic="airquality/edge/edge1/summary", payload=summary_payload),
            )
            self.assertEqual(len(worker.batch_logs), 1)
            self.assertEqual(worker.duplicates_dropped, 1)
            self.assertEqual(worker.batch_logs[0]["edge_node_id"], "edge1")
            self.assertIn("timestamp_received", worker.batch_logs[0])

            run_summary = worker.build_run_summary()
            self.assertEqual(run_summary["total_raw_msgs"], 20)
            self.assertEqual(run_summary["total_central_msgs_in"], 1)
            self.assertEqual(run_summary["duplicates_dropped"], 1)
            self.assertEqual(run_summary["batches_per_edge"], {"edge1": 1})
            self.assertEqual(run_summary["msg_reduction_pct"], 95.0)
            self.assertGreater(run_summary["byte_reduction_pct"], 80.0)

            batches_path, summary_path = worker.save_logs()
            self.assertTrue(os.path.exists(batches_path))
            self.assertTrue(os.path.exists(summary_path))

    def test_centralized_mode_processes_raw_per_zone(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            worker = CentralServerWorker(
                mode="centralized",
                experiment_name="cent_unit",
                window_seconds=5.0,
                log_dir=tmpdir,
            )
            now_ns = time.time_ns()
            for zone_id in ("zone1", "zone2"):
                for seq in range(1, 5):
                    raw = json.dumps({
                        "msg_id": f"{zone_id}-{seq}",
                        "sensor_id": f"s-{zone_id}",
                        "zone_id": zone_id,
                        "seq": seq,
                        "ts_created_ns": now_ns - 50_000_000,
                        "pm25": 18.0 + seq,
                        "pm10": 30.0 + seq,
                        "temp": 29.0,
                        "humidity": 65.0,
                    }).encode("utf-8")
                    worker.on_message(
                        None,
                        None,
                        SimpleNamespace(topic=f"airquality/raw/{zone_id}/s1", payload=raw),
                    )

            worker.flush_centralized_windows()
            self.assertEqual(len(worker.batch_logs), 2)

            run_summary = worker.build_run_summary()
            self.assertEqual(run_summary["total_raw_msgs"], 8)
            self.assertEqual(run_summary["total_central_msgs_in"], 8)
            self.assertEqual(run_summary["msg_reduction_pct"], 0.0)
            self.assertEqual(run_summary["byte_reduction_pct"], 0.0)


if __name__ == "__main__":
    unittest.main()
