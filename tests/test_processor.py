"""Unit test untuk modul validasi, filtering IQR, klasifikasi, dan agregasi jendela."""

import time
import unittest

from src.common.processor import (
    classify_air_quality,
    filter_outliers,
    process_window,
    validate_reading,
)


def _sample_record(pm25=20.0, pm10=35.0, temp=29.0, humidity=65.0, seq=1):
    return {
        "msg_id": f"m-{seq}",
        "sensor_id": "sensor_1",
        "zone_id": "zone1",
        "seq": seq,
        "ts_created_ns": time.time_ns(),
        "pm25": pm25,
        "pm10": pm10,
        "temp": temp,
        "humidity": humidity,
    }


class TestProcessor(unittest.TestCase):
    def test_validate_reading_valid_and_invalid(self):
        ok, err = validate_reading(_sample_record())
        self.assertTrue(ok)
        self.assertIsNone(err)

        bad_neg, err_neg = validate_reading(_sample_record(pm25=-5.0))
        self.assertFalse(bad_neg)
        self.assertIn("diluar_batas", err_neg)

        bad_null, err_null = validate_reading(_sample_record(pm25=None))
        self.assertFalse(bad_null)
        self.assertIn("field_hilang", err_null)

        bad_hum, err_hum = validate_reading(_sample_record(humidity=120.0))
        self.assertFalse(bad_hum)
        self.assertIn("diluar_batas", err_hum)

    def test_filter_outliers_removes_spike(self):
        records = [
            _sample_record(pm25=20.0, pm10=30.0, seq=1),
            _sample_record(pm25=21.0, pm10=31.0, seq=2),
            _sample_record(pm25=22.0, pm10=32.0, seq=3),
            _sample_record(pm25=23.0, pm10=33.0, seq=4),
            _sample_record(pm25=480.0, pm10=700.0, seq=5),
        ]
        clean, dropped = filter_outliers(records)
        self.assertEqual(dropped, 1)
        self.assertEqual(len(clean), 4)

    def test_classify_air_quality(self):
        self.assertEqual(classify_air_quality(10.0, 40.0), "Baik")
        self.assertEqual(classify_air_quality(25.0, 50.0), "Sedang")
        self.assertEqual(classify_air_quality(10.0, 360.0), "Berbahaya")

    def test_process_window_aggregation(self):
        now = time.time_ns()
        records = [
            _sample_record(pm25=20.0, pm10=30.0, seq=1),
            _sample_record(pm25=22.0, pm10=34.0, seq=2),
            _sample_record(pm25=21.0, pm10=32.0, seq=3),
            _sample_record(pm25=23.0, pm10=36.0, seq=4),
            _sample_record(pm25=-10.0, pm10=30.0, seq=5),     # invalid
            _sample_record(pm25=480.0, pm10=600.0, seq=6),     # spike outlier
        ]
        summary = process_window(records, "edge1", "zone1", now - 5_000_000_000, now)
        self.assertEqual(summary["raw_count"], 6)
        self.assertEqual(summary["valid_count"], 4)
        self.assertEqual(summary["invalid_count"], 1)
        self.assertEqual(summary["outlier_count"], 1)
        self.assertEqual(summary["dropped_count"], 2)
        self.assertEqual(summary["avg_pm25"], 21.5)
        self.assertEqual(summary["aqi_status"], "Sedang")

    def test_validate_accepts_temperature_and_timestamp_schema(self):
        rec = {
            "sensor_id": "SENSOR_01",
            "zone_id": "zone1",
            "seq": 1,
            "timestamp": "2026-12-12T10:00:00.000+07:00",
            "ts_created_ns": time.time_ns(),
            "pm25": 11.2,
            "pm10": 18.4,
            "temperature": 28.5,
            "humidity": 65.0,
        }
        ok, err = validate_reading(rec)
        self.assertTrue(ok, msg=err)
        now = time.time_ns()
        summary = process_window([rec], "edge1", "zone1", now - 1_000_000_000, now)
        self.assertEqual(summary["valid_count"], 1)
        self.assertEqual(summary["sensors_seen"], ["SENSOR_01"])
        self.assertIn("timestamp_processed", summary)


if __name__ == "__main__":
    unittest.main()
