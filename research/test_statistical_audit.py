import unittest

import numpy as np

from audit_metrics import (Ledger, deflated_sharpes, fill_markouts, probabilistic_sharpe,
                           sharpe_threshold, training_masks)


class StatisticalAuditTests(unittest.TestCase):
    def test_purge_and_embargo_intersect_information_interval(self):
        start = np.array([0, 3, 4, 7, 8, 14, 17, 22])
        end = np.array([1, 4, 5, 8, 8, 21, 20, 23])
        kept, purged, embargoed = training_masks(start, end, 20, [(4, 8)])
        np.testing.assert_array_equal(np.flatnonzero(kept), [0, 4])
        np.testing.assert_array_equal(np.flatnonzero(purged), [5, 6])
        np.testing.assert_array_equal(np.flatnonzero(embargoed), [1, 2, 3])

    def test_deflated_sharpe_reproduces_published_example(self):
        ratio = 2.5 / np.sqrt(250)
        threshold = sharpe_threshold(0.002, 100)
        self.assertAlmostEqual(probabilistic_sharpe(ratio, threshold, 1250, -3, 10), 0.90, places=2)
        reduced = sharpe_threshold(0.002, 46)
        self.assertAlmostEqual(probabilistic_sharpe(ratio, reduced, 1250, -3, 10), 0.9505, places=4)
        self.assertEqual(sharpe_threshold(0.002, 1), 0)

    def test_dsr_uses_sessions_and_all_attempts(self):
        returns = np.array([[0.02, -0.01, 0.03, 0.01, 0.07],
                            [-0.03, 0.04, 0.00, 0.02, -0.05],
                            [0, 0, 0, 0, 0]])
        scores, details = deflated_sharpes(returns)
        self.assertEqual(details["trials_attempted"], 3)
        self.assertEqual(details["session_observations"], 5)
        self.assertEqual(details["finite_trial_sharpes"], 2)
        self.assertEqual(scores[2], {})
        self.assertLess(scores[0]["deflated_sharpe_ratio"], scores[0]["psr_zero"])

    def test_markout_excludes_gaps_and_exact_fold_end(self):
        mid = np.array([100_000, 100_100, 100_200, 100_300, 100_400, 100_500])
        record = np.arange(1, 7)
        time = np.array([0, 110, 1000, 1050, 1100, 1200]) * 1_000_000
        segment = np.array([1, 1, 1, 2, 2, 2])
        segment_end = np.array([2, 2, 2, 5, 5, 5])
        # A buy at zero has a zero move at 100ms and a +2c move at 1s.
        # A missing record or a segment gap prevents as-of attribution.
        # The sell at 1100ms has its 100ms horizon exactly at the fold end.
        result = fill_markouts(
            record, time, segment, segment_end, mid, np.array([1, 3, 5, 99]),
            np.array([0, 1000, 1100, 10]) * 1_000_000, np.array([1, 1, -1, -1]),
            np.array([99_900, 100_200, 100_400, 100_100]), np.array([10, 20, 5, 10]),
            np.array([-0.01, -0.02, 0.005, 0]), 1_200_000_000)
        first = result[100_000_000].aggregate()
        self.assertEqual(first["fills"], 1)
        self.assertAlmostEqual(first["gross_cents_per_share"], 1)
        self.assertAlmostEqual(first["net_cents_per_share"], 1.1)
        second = result[1_000_000_000].aggregate()
        self.assertEqual(second["fills"], 1)
        self.assertAlmostEqual(second["gross_cents_per_share"], 3)
        self.assertAlmostEqual(second["mid_move_cents_per_share"], 2)

    def test_fifo_ledger_handles_partials_and_position_flips(self):
        ledger = Ledger()
        ledger.fill(1, 100_000, 10)
        ledger.fill(1, 110_000, 5)
        ledger.fill(-1, 120_000, 12)
        self.assertEqual(ledger.inventory, 3)
        self.assertEqual(ledger.mark(125_000), (22, 4.5))
        ledger.fill(-1, 130_000, 5)
        self.assertEqual(ledger.inventory, -2)
        self.assertEqual(ledger.mark(120_000), (28, 2))


if __name__ == "__main__":
    unittest.main()
