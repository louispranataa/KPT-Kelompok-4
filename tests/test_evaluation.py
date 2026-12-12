"""Unit test untuk modul evaluasi dan generasi grafik Matplotlib."""

import os
import tempfile
import unittest
import pandas as pd

from src.evaluation.evaluate import evaluate


class TestEvaluation(unittest.TestCase):
    def test_evaluate_generates_table_and_charts(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            raw_dir = os.path.join(tmpdir, "raw_logs")
            res_dir = os.path.join(tmpdir, "results")
            os.makedirs(raw_dir)

            sample_rows = [
                ("low_centralized", "centralized", 40, 40, 0.0, 7600, 7600, 0.0, 0.0, 1.1, 250.0, 2.0, 0.06),
                ("low_distributed", "distributed", 40, 2, 95.0, 7600, 1200, 84.2, 1.0, 0.03, 120.0, 2.1, 0.03),
                ("high_centralized", "centralized", 1000, 1000, 0.0, 190000, 190000, 0.0, 0.0, 4.5, 410.0, 50.0, 0.45),
                ("high_distributed", "distributed", 1000, 4, 99.6, 190000, 2400, 98.7, 2.1, 0.04, 130.0, 51.0, 0.05),
            ]
            cols = [
                "experiment_name", "mode", "total_raw_msgs", "total_central_msgs_in",
                "msg_reduction_pct", "total_raw_bytes", "total_central_bytes_in",
                "byte_reduction_pct", "avg_edge_proc_ms", "avg_central_proc_ms",
                "avg_last_raw_latency_ms", "throughput_raw_msgs_s", "central_cpu_time_s",
            ]
            for row in sample_rows:
                pd.DataFrame([dict(zip(cols, row))]).to_csv(
                    os.path.join(raw_dir, f"{row[0]}_summary.csv"),
                    index=False,
                )

            df, table_path, charts = evaluate(raw_dir, res_dir)
            self.assertEqual(len(df), 4)
            self.assertTrue(os.path.exists(table_path))
            self.assertEqual(len(charts), 3)
            for path in charts:
                self.assertTrue(os.path.exists(path))
                self.assertGreater(os.path.getsize(path), 0)


if __name__ == "__main__":
    unittest.main()
