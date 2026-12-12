"""Unit test untuk modul evaluasi statistik multi-replikasi Tahap 6."""

import os
import tempfile
import unittest
import pandas as pd

from src.evaluation.evaluate_stage6 import evaluate_stage6


class TestStage6Evaluation(unittest.TestCase):
    def test_evaluate_stage6_computes_stats_and_charts(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            raw_dir = os.path.join(tmpdir, "raw_logs")
            res_dir = os.path.join(tmpdir, "results")
            os.makedirs(raw_dir)

            cols = [
                "experiment_name", "mode", "duration_s", "total_raw_msgs",
                "total_central_msgs_in", "msg_reduction_pct", "total_raw_bytes",
                "total_central_bytes_in", "byte_reduction_pct", "avg_edge_proc_ms",
                "avg_central_proc_ms", "avg_last_raw_latency_ms", "avg_win_end_latency_ms",
                "throughput_raw_msgs_s", "central_cpu_time_s", "central_cpu_util_pct",
            ]
            for rep in (1, 2):
                pd.DataFrame([dict(zip(cols, (
                    f"stage6_centralized_rep{rep}", "centralized", 20.0, 1000,
                    1000, 0.0, 210000, 210000, 0.0, 0.0, 3.2 + rep * 0.1,
                    700.0 + rep * 5, 5.0, 50.0, 0.8, 4.0,
                )))]).to_csv(os.path.join(raw_dir, f"stage6_centralized_rep{rep}_summary.csv"), index=False)

                pd.DataFrame([dict(zip(cols, (
                    f"stage6_distributed_rep{rep}", "distributed", 20.0, 1000,
                    6, 99.4, 210000, 4800, 97.7, 2.5, 0.03,
                    620.0 + rep * 5, 11.0, 50.0, 0.04, 0.2,
                )))]).to_csv(os.path.join(raw_dir, f"stage6_distributed_rep{rep}_summary.csv"), index=False)

            df, stats_df, reps_path, stats_path, charts = evaluate_stage6(raw_dir, res_dir)
            self.assertEqual(len(df), 4)
            self.assertEqual(len(stats_df), 2)
            self.assertTrue(os.path.exists(reps_path))
            self.assertTrue(os.path.exists(stats_path))
            self.assertEqual(len(charts), 4)
            for c in charts:
                self.assertTrue(os.path.exists(c))


if __name__ == "__main__":
    unittest.main()
