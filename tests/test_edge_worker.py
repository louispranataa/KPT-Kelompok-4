"""Unit test untuk EdgeNodeWorker (buffering, malformed JSON, dan publikasi summary/alert)."""

import json
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock

from src.edge.edge_node import EdgeNodeWorker


class TestEdgeNodeWorker(unittest.TestCase):
    def test_flush_window_publishes_summary_and_alert(self):
        worker = EdgeNodeWorker(edge_id="edge1", zone_id="zone1", window_seconds=5.0, qos=1)
        mock_client = MagicMock()
        worker.client = mock_client

        # Simulasi 4 pesan valid dengan PM2.5 tinggi ("Tidak Sehat") + 1 JSON rusak
        for seq in range(1, 5):
            payload = json.dumps({
                "msg_id": f"m-{seq}",
                "sensor_id": "sensor_1",
                "zone_id": "zone1",
                "seq": seq,
                "ts_created_ns": 1_700_000_000_000_000_000 + seq,
                "pm25": 95.0,
                "pm10": 130.0,
                "temp": 30.0,
                "humidity": 65.0,
            }).encode("utf-8")
            worker.on_message(None, None, SimpleNamespace(payload=payload))

        worker.on_message(None, None, SimpleNamespace(payload=b"{invalid-json"))
        worker.flush_window()

        self.assertEqual(worker.total_raw_in, 5)
        self.assertEqual(worker.total_windows_sent, 1)
        self.assertEqual(worker.total_alerts_sent, 1)

        topics = [call.args[0] for call in mock_client.publish.call_args_list]
        self.assertIn("airquality/edge/edge1/summary", topics)
        self.assertIn("airquality/edge/edge1/alert", topics)

        summary_json = json.loads(mock_client.publish.call_args_list[0].args[1])
        self.assertEqual(summary_json["raw_count"], 5)
        self.assertEqual(summary_json["valid_count"], 4)
        self.assertEqual(summary_json["dropped_count"], 1)
        self.assertEqual(summary_json["aqi_status"], "Tidak Sehat")
        self.assertGreater(summary_json["raw_bytes_in"], 0)

    def test_assigned_sensors_filtering_and_metadata(self):
        worker = EdgeNodeWorker(
            edge_id="edge_node_1",
            zone_id="zone1",
            window_seconds=5.0,
            qos=1,
            assigned_sensors=["SENSOR_01", "SENSOR_02"],
        )
        mock_client = MagicMock()
        worker.client = mock_client

        # Kirim pesan dari SENSOR_01 (diterima) dan SENSOR_03 (diabaikan oleh Edge 1)
        for sid in ("SENSOR_01", "SENSOR_03"):
            payload = json.dumps({
                "sensor_id": sid,
                "zone_id": "zone1",
                "seq": 1,
                "timestamp": "2026-12-12T10:00:00.000+07:00",
                "ts_created_ns": 1_700_000_000_000_000_000,
                "pm25": 10.0,
                "pm10": 20.0,
                "temperature": 28.0,
                "humidity": 65.0,
            }).encode("utf-8")
            worker.on_message(None, None, SimpleNamespace(payload=payload))

        worker.flush_window()
        self.assertEqual(worker.total_raw_in, 1)
        summary_json = json.loads(mock_client.publish.call_args_list[0].args[1])
        self.assertEqual(summary_json["edge_id"], "edge_node_1")
        self.assertEqual(summary_json["sensors_seen"], ["SENSOR_01"])
        self.assertIn("node_pid", summary_json)
        self.assertIn("timestamp_processed", summary_json)
        self.assertIn("proc_time_ms", summary_json)


if __name__ == "__main__":
    unittest.main()
