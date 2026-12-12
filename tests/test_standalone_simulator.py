"""Unit test untuk standalone IoT Sensor Simulator (SENSOR_01..SENSOR_04)."""

import json
import os
import random
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from src.simulator.standalone_simulator import (
    SENSOR_PROFILES,
    generate_sensor_reading,
    run_simulation,
    validate_sensor_payload,
)


class TestStandaloneSimulator(unittest.TestCase):
    def test_sensor_ids_and_valid_ranges(self):
        ids = [p["sensor_id"] for p in SENSOR_PROFILES]
        self.assertEqual(ids, ["SENSOR_01", "SENSOR_02", "SENSOR_03", "SENSOR_04"])

        rng = random.Random(42)
        for profile in SENSOR_PROFILES:
            for seq in range(1, 6):
                payload = generate_sensor_reading(profile, seq=seq, rng=rng)
                ok, err = validate_sensor_payload(payload)
                self.assertTrue(ok, msg=f"Payload gagal validasi: {err}")
                # Pastikan dapat diserialisasi ke JSON
                encoded = json.dumps(payload)
                self.assertIn(profile["sensor_id"], encoded)

    def test_validate_rejects_out_of_range_and_inconsistency(self):
        rng = random.Random(42)
        payload = generate_sensor_reading(SENSOR_PROFILES[0], seq=1, rng=rng)
        payload["humidity"] = 120.0
        ok, err = validate_sensor_payload(payload)
        self.assertFalse(ok)
        self.assertIn("humidity", err)

        payload2 = generate_sensor_reading(SENSOR_PROFILES[0], seq=1, rng=rng)
        payload2["pm10"] = 5.0
        payload2["pm25"] = 20.0
        ok2, err2 = validate_sensor_payload(payload2)
        self.assertFalse(ok2)
        self.assertIn("Inkonsistensi fisik", err2)

    def test_run_simulation_creates_log_and_valid_records(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = os.path.join(tmpdir, "sim.log")
            stats = run_simulation(interval_sec=0.01, cycles=3, seed=42, log_file=log_path)
            self.assertEqual(stats["total"], 12)
            self.assertEqual(stats["valid"], 12)
            self.assertEqual(stats["invalid"], 0)
            self.assertTrue(os.path.exists(log_path))

    @patch("src.simulator.standalone_simulator.connect_mqtt_with_retry")
    def test_run_simulation_with_mqtt_publishes_to_expected_topics(self, mock_connect):
        mock_client = MagicMock()
        mock_client.publish.return_value = type("PubInfo", (), {"rc": 0})()
        mock_connect.return_value = mock_client

        with tempfile.TemporaryDirectory() as tmpdir:
            log_path = os.path.join(tmpdir, "sim_mqtt.log")
            stats = run_simulation(
                interval_sec=0.01,
                cycles=2,
                seed=42,
                log_file=log_path,
                enable_mqtt=True,
                mqtt_host="localhost",
                mqtt_port=1883,
                mqtt_qos=1,
            )
            self.assertEqual(stats["published"], 8)
            topics = [call.args[0] for call in mock_client.publish.call_args_list]
            self.assertIn("airquality/raw/zone1/SENSOR_01", topics)
            self.assertIn("airquality/raw/zone1/SENSOR_02", topics)
            self.assertIn("airquality/raw/zone2/SENSOR_03", topics)
            self.assertIn("airquality/raw/zone2/SENSOR_04", topics)


if __name__ == "__main__":
    unittest.main()
