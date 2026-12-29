"""Statistical and accounting primitives for the chronological audit."""

from collections import deque
from dataclasses import dataclass
import math
from statistics import NormalDist

import numpy as np


NORMAL = NormalDist()
EULER_MASCHERONI = 0.5772156649015329
MARKOUTS_NS = (100_000_000, 1_000_000_000)


def training_masks(start, end, test_start, embargoes):
    """Return disjoint keep, purged and embargoed masks for closed label spans."""
    candidates = start < test_start
    purged = candidates & (end >= test_start)
    after_purge = candidates & ~purged
    embargoed = np.zeros(len(start), dtype=bool)
    for left, right in embargoes:
        embargoed |= after_purge & (start < right) & (end >= left)
    return after_purge & ~embargoed, purged, embargoed


def sharpe_threshold(variance, trials):
    """Expected maximum Sharpe under a zero-Sharpe null."""
    if trials < 1 or variance < 0:
        raise ValueError("invalid trial count or Sharpe variance")
    if trials == 1 or variance == 0:
        return 0.0
    return math.sqrt(variance) * (
        (1 - EULER_MASCHERONI) * NORMAL.inv_cdf(1 - 1 / trials)
        + EULER_MASCHERONI * NORMAL.inv_cdf(1 - 1 / (trials * math.e))
    )


def probabilistic_sharpe(sharpe, threshold, count, skew, kurtosis):
    denominator = 1 - skew * sharpe + (kurtosis - 1) * sharpe ** 2 / 4
    if count < 4 or denominator <= 0:
        return None
    return NORMAL.cdf((sharpe - threshold) * math.sqrt((count - 1) / denominator))


def deflated_sharpes(daily_returns):
    """Rows are attempted configurations. Columns are held-out sessions."""
    if daily_returns.ndim != 2 or daily_returns.shape[1] < 4 or not np.isfinite(daily_returns).all():
        raise ValueError("DSR requires at least four finite, aligned session returns per trial")
    trial_count, days = daily_returns.shape
    sample_std = daily_returns.std(axis=1, ddof=1)
    valid = sample_std > 0
    if valid.sum() < 2:
        raise ValueError("DSR needs at least two trials with nonconstant returns")
    sharpe = daily_returns[valid].mean(axis=1) / sample_std[valid]
    variance = float(np.var(sharpe, ddof=1))
    threshold = sharpe_threshold(variance, trial_count)
    corr = np.corrcoef(daily_returns[valid])
    average_correlation = float(corr[np.triu_indices(len(sharpe), 1)].mean())
    outputs = [{} for _ in range(trial_count)]
    for index, ratio in zip(np.flatnonzero(valid), sharpe, strict=True):
        returns = daily_returns[index]
        centered = returns - returns.mean()
        standardized = centered / np.sqrt(np.mean(centered ** 2))
        skew = float(np.mean(standardized ** 3))
        kurtosis = float(np.mean(standardized ** 4))
        outputs[index] = {
            "sharpe_per_session": float(ratio), "skewness": skew, "kurtosis": kurtosis,
            "psr_zero": probabilistic_sharpe(ratio, 0, days, skew, kurtosis),
            "deflated_sharpe_ratio": probabilistic_sharpe(ratio, threshold, days, skew, kurtosis),
        }
    return outputs, {"trials_attempted": trial_count, "finite_trial_sharpes": int(valid.sum()),
                     "session_observations": days, "sharpe_variance": variance,
                     "benchmark_sharpe_per_session": threshold,
                     "mean_pairwise_return_correlation": average_correlation}


@dataclass
class Markout:
    fills: int = 0
    shares: int = 0
    sum_gross_price4: float = 0
    sum_mid_move_price4: float = 0
    fee_usd: float = 0

    def aggregate(self):
        return {
            "fills": self.fills, "shares": self.shares,
            "gross_cents_per_share": self.sum_gross_price4 / (100 * self.shares) if self.shares else None,
            "net_cents_per_share": ((self.sum_gross_price4 / 100 - 100 * self.fee_usd) / self.shares
                                    if self.shares else None),
            "mid_move_cents_per_share": (self.sum_mid_move_price4 / (100 * self.shares)
                                         if self.shares else None),
        }


def fill_markouts(record, time, segment, segment_end, mid, fill_record, fill_time, side,
                   price4, shares, fee, fold_end):
    """As-of midpoint markouts, with no interpolation through gaps or across a fold."""
    result = {horizon: Markout() for horizon in MARKOUTS_NS}
    position = np.searchsorted(record, fill_record)
    if len(position) == 0:
        return result
    anchor = np.minimum(position, len(record) - 1)
    matched = ((position < len(record)) & (record[anchor] == fill_record) &
               (time[anchor] == fill_time))
    for horizon, values in result.items():
        target_time = fill_time + horizon
        target = np.searchsorted(time, target_time, side="right") - 1
        valid = (matched & (target_time < fold_end) & (target_time <= time[segment_end[anchor]]) &
                 (segment[anchor] == segment[target]))
        values.fills = int(valid.sum())
        values.shares = int(shares[valid].sum())
        values.sum_gross_price4 = float((side[valid] * shares[valid]) @ (mid[target[valid]] - price4[valid]))
        values.sum_mid_move_price4 = float((side[valid] * shares[valid]) @ (mid[target[valid]] - mid[anchor[valid]]))
        values.fee_usd = float(fee[valid].sum())
    return result


class Ledger:
    def __init__(self):
        self.lots = deque()
        self.cash_price4 = 0
        self.realized_price4 = 0
        self.inventory = 0

    def fill(self, side, price4, shares):
        self.cash_price4 -= side * price4 * shares
        self.inventory += side * shares
        remaining = shares
        while self.lots and remaining and self.lots[0][0] != side:
            old_side, old_price, old_shares = self.lots.popleft()
            closed = min(old_shares, remaining)
            self.realized_price4 += old_side * (price4 - old_price) * closed
            remaining -= closed
            if closed < old_shares:
                self.lots.appendleft((old_side, old_price, old_shares - closed))
        if remaining:
            self.lots.append((side, price4, remaining))

    def mark(self, midpoint_price4):
        unrealized = sum(side * shares * (midpoint_price4 - price)
                         for side, price, shares in self.lots)
        total = self.cash_price4 + self.inventory * midpoint_price4
        if abs(total - (self.realized_price4 + unrealized)) > 1e-6:
            raise ValueError("FIFO lots do not reconcile to cash plus marked inventory")
        return self.realized_price4 / 10_000, unrealized / 10_000
