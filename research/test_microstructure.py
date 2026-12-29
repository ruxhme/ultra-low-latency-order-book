import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest

import numpy as np
import polars as pl

from microstructure import COLUMNS, SECOND, build_research, fit_markov, order_flow_imbalance


class MicrostructureTests(unittest.TestCase):
    def test_ofi_changes_and_segment_reset(self):
        columns = [
            [1, 1, 1, 1, 1, 1, 1, 2],  # segment
            [100, 101, 101, 100, 100, 100, 100, 95],
            [10, 12, 18, 7, 7, 7, 7, 100],
            [105, 105, 105, 105, 104, 104, 105, 110],
            [20, 20, 20, 20, 15, 17, 10, 2],
        ]
        np.testing.assert_array_equal(
            order_flow_imbalance(*(np.array(column) for column in columns)),
            [0, 12, 6, -18, -15, -2, 17, 0],
        )

    def test_markov_wait_then_jump_and_mirror(self):
        offsets, supported = fit_markov(np.array([7, 8]), np.array([8, 8]), np.array([0.0, 50.0]))
        self.assertTrue(supported[7] and supported[1])
        self.assertFalse(supported[4])
        self.assertEqual(offsets[1][7], 50)
        self.assertEqual(offsets[1][1], -50)
        self.assertEqual(offsets[5][7], 250)
        self.assertEqual(offsets[5][4], 0)
        with self.assertRaisesRegex(ValueError, "requires observed"):
            fit_markov(np.array([7]), np.array([7]), np.array([0.0]))

    def test_training_unchanged_when_held_out_prices_change(self):
        rows = np.arange(6_001, dtype=np.int64)
        time = rows * (SECOND // 20)
        mid = 100_000 + (rows // 11 % 7) * 100
        data = dict(zip(COLUMNS, [rows + 1, time, np.ones_like(rows), mid - 50,
                                  (rows % 17 + 2) * 10, mid + 50, (rows % 13 + 2) * 12], strict=True))
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            frames = [pl.DataFrame(data), pl.DataFrame({
                **data, "bid_price4": data["bid_price4"] + np.where(time >= 180 * SECOND, 900, 0),
                "ask_price4": data["ask_price4"] + np.where(time >= 180 * SECOND, 900, 0),
            })]
            reports = []
            for index, frame in enumerate(frames):
                out = root / str(index)
                source = root / f"{index}.csv"
                frame.write_csv(source)
                with contextlib.redirect_stdout(io.StringIO()):
                    build_research(source, out, 0.6, 100)
                reports.append(json.loads((out / "report.json").read_text()))
                signals = pl.read_csv(out / "signals.csv")
                self.assertEqual(signals["timestamp_ns"].min(), 180 * SECOND)
                self.assertTrue((signals["fair_price4"] >= signals["bid_price4"]).all())
                self.assertTrue((signals["fair_price4"] <= signals["ask_price4"]).all())
            self.assertEqual(reports[0]["markov"]["offsets_price4"], reports[1]["markov"]["offsets_price4"])
            self.assertEqual(reports[0]["ofi_forecast_100ms"]["fit_price4_per_share"],
                             reports[1]["ofi_forecast_100ms"]["fit_price4_per_share"])
            self.assertEqual(reports[0]["training_mid_variance_usd2_per_s"],
                             reports[1]["training_mid_variance_usd2_per_s"])


if __name__ == "__main__":
    unittest.main()
