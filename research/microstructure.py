"""Fit microstructure signals on a Nasdaq BBO export, then emit held-out quote signals."""

import argparse
import json
from pathlib import Path

import numpy as np
import polars as pl


SECOND = 1_000_000_000
WINDOWS_NS = (SECOND // 10, SECOND, 10 * SECOND)
HORIZONS = (1, 2, 5)
IMBALANCE_BINS = 9
SPREAD_BINS = 4
COLUMNS = ("record", "timestamp_ns", "segment", "bid_price4", "bid_shares",
           "ask_price4", "ask_shares")


def load_bbo(path):
    frame = pl.read_csv(path, schema_overrides={name: pl.Int64 for name in COLUMNS})
    if tuple(frame.columns) != COLUMNS or frame.height < 3 or frame.null_count().row(0) != (0,) * len(COLUMNS):
        raise ValueError("expected a nonempty ITCH BBO CSV with seven complete columns")
    record, time, segment, bid, bid_size, ask, ask_size = (frame[c].to_numpy() for c in COLUMNS)
    if (record[0] <= 0 or segment[0] <= 0 or np.any(np.diff(record) <= 0) or
            time[0] < 0 or time[-1] >= 86_400 * SECOND or np.any(np.diff(time) < 0) or
            np.any(np.diff(segment) < 0) or np.any(bid <= 0) or np.any(ask <= bid) or
            np.any(ask > np.iinfo(np.uint32).max) or np.any(bid_size <= 0) or np.any(ask_size <= 0)):
        raise ValueError("BBO rows must be ordered, segmented and have valid prices and sizes")
    return record, time, segment, bid, bid_size, ask, ask_size


def order_flow_imbalance(segment, bid, bid_size, ask, ask_size):
    """Cont–Kukanov–Stoikov contribution in shares for consecutive BBO states."""
    previous_bid, next_bid = bid[:-1], bid[1:]
    previous_ask, next_ask = ask[:-1], ask[1:]
    changes = (np.where(next_bid >= previous_bid, bid_size[1:], 0)
               - np.where(next_bid <= previous_bid, bid_size[:-1], 0)
               - np.where(next_ask <= previous_ask, ask_size[1:], 0)
               + np.where(next_ask >= previous_ask, ask_size[:-1], 0))
    return np.r_[0, np.where(segment[:-1] == segment[1:], changes, 0)]


def segment_bounds(segments):
    rows = np.arange(len(segments))
    new = np.r_[True, segments[1:] != segments[:-1]]
    starts = np.maximum.accumulate(np.where(new, rows, 0))
    ends = np.minimum.accumulate(np.where(np.r_[new[1:], True], rows, len(rows))[::-1])[::-1]
    return starts, ends


def linear_fit(x, y):
    mean_x, mean_y = x.mean(), y.mean()
    centered_x = x - mean_x
    denominator = centered_x @ centered_x
    if denominator == 0:
        raise ValueError("training OFI is constant")
    slope = float(centered_x @ (y - mean_y) / denominator)
    return slope, float(mean_y - slope * mean_x)


def ofi_buckets(time, segment, end, mid, cumulative, split, tick):
    frames = []
    results = {}
    for width in WINDOWS_NS:
        edges = np.arange((time[0] // width + 1) * width, time[-1] + 1, width)
        before = np.searchsorted(time, edges - width, side="right") - 1
        after = np.searchsorted(time, edges, side="right") - 1
        valid = (before >= 0) & (segment[before] == segment[after]) & (edges <= time[end[after]])
        train = valid & (edges < split)
        test = valid & (edges - width >= split)
        x = cumulative[after + 1] - cumulative[before + 1]
        y = (mid[after] - mid[before]) / tick
        if train.sum() < 2 or test.sum() < 2:
            raise ValueError(f"insufficient complete train/test buckets at {width} ns")
        slope, intercept = linear_fit(x[train], y[train])
        error = y[test] - (intercept + slope * x[test])
        total = np.sum((y[test] - y[test].mean()) ** 2)
        results[str(width)] = {
            "train_buckets": int(train.sum()), "test_buckets": int(test.sum()),
            "fit_ticks_per_share": slope, "fit_intercept_ticks": intercept,
            "test_r2": float(1 - (error @ error) / total) if total > 0 else None,
        }
        keep = train | test
        frames.append(pl.DataFrame({
            "window_ns": np.full(keep.sum(), width), "end_ns": edges[keep],
            "split": np.where(train[keep], "train", "test"),
            "ofi_shares": x[keep], "mid_change_ticks": y[keep],
        }))
    return pl.concat(frames), results


def state_index(bid, bid_size, ask, ask_size, tick):
    imbalance = bid_size / (bid_size.astype(float) + ask_size)
    imbalance_bin = np.rint(imbalance * (IMBALANCE_BINS - 1)).astype(int)
    spread_bin = np.minimum((ask - bid + tick - 1) // tick, SPREAD_BINS) - 1
    return spread_bin * IMBALANCE_BINS + imbalance_bin


def markov_counts(origin, destination, delta):
    """Accumulate mirrored transitions and rewards in a form that pools across sessions."""
    size = IMBALANCE_BINS * SPREAD_BINS
    mirror = np.arange(size).reshape(SPREAD_BINS, IMBALANCE_BINS)[:, ::-1].ravel()
    source = np.r_[origin, mirror[origin]]
    target = np.r_[destination, mirror[destination]]
    reward = np.r_[delta, -delta]
    unchanged = reward == 0
    no_jump = np.zeros((size, size))
    post_jump = np.zeros_like(no_jump)
    np.add.at(no_jump, (source[unchanged], target[unchanged]), 1)
    np.add.at(post_jump, (source[~unchanged], target[~unchanged]), 1)
    immediate = np.bincount(source, weights=reward, minlength=size)
    return no_jump, post_jump, immediate


def fit_markov(origin, destination, delta):
    """Fit the no-jump and post-jump matrices with mirrored imbalance states."""
    return solve_markov(*markov_counts(origin, destination, delta))


def solve_markov(no_jump, post_jump, immediate):
    if not post_jump.any():
        raise ValueError("Markov fit requires observed mid-price jumps")
    size = len(immediate)

    # A state can be used only if a fitted path to a jump exists. Paths into
    # unsupported states terminate with zero correction.
    supported = post_jump.sum(axis=1) > 0
    while True:
        expanded = supported | (no_jump[:, supported].sum(axis=1) > 0)
        if np.array_equal(expanded, supported):
            break
        supported = expanded
    active = np.ix_(supported, supported)
    counts = no_jump.sum(axis=1) + post_jump.sum(axis=1)
    system = np.diag(counts[supported]) - no_jump[active]
    rhs = np.column_stack((immediate[supported], post_jump[active]))
    solution = np.linalg.solve(system, rhs)
    first = np.zeros(size)
    first[supported] = solution[:, 0]
    transition = np.zeros_like(no_jump)
    transition[active] = solution[:, 1:]
    offsets = {}
    increment = first.copy()
    cumulative = np.zeros(size)
    for step in range(1, max(HORIZONS) + 1):
        cumulative += increment
        if step in HORIZONS:
            offsets[step] = cumulative.copy()
        increment = transition @ increment
    return offsets, supported


def markov_metrics(changed, time, segment, mid, weighted, state, offsets, split, tick):
    before = changed[:-1]
    after = changed[1:]
    jumps = after[(segment[before] == segment[after]) & (mid[before] != mid[after])]
    test = changed[time[changed] >= split]
    next_jump = np.searchsorted(jumps, test, side="right")
    results = {}
    for steps, correction in offsets.items():
        label = next_jump + steps - 1
        future = jumps[np.minimum(label, len(jumps) - 1)]
        valid = (label < len(jumps)) & (segment[test] == segment[future])
        current = test[valid]
        answer = mid[future[valid]]
        if len(current) == 0:
            raise ValueError(f"no held-out labels for the {steps}-jump horizon")
        predictions = (mid[current], weighted[current], mid[current] + correction[state[current]])
        results[str(steps)] = {"samples": len(current), **{
            name: float(np.sqrt(np.mean(((prediction - answer) / tick) ** 2)))
            for name, prediction in zip(("mid_rmse_ticks", "weighted_mid_rmse_ticks",
                                         "markov_rmse_ticks"), predictions, strict=True)
        }}
    return results


def forecast_ofi(time, segment, start, end, mid, cumulative, split, tick):
    width = WINDOWS_NS[0]
    rows = np.arange(len(time))
    trailing_start = np.maximum(start, np.searchsorted(time, time - width, side="right"))
    trailing_ofi = cumulative[rows + 1] - cumulative[trailing_start]
    target_time = time + width
    future = np.searchsorted(time, target_time, side="right") - 1
    valid = ((time[start] <= time - width) & (target_time <= time[end]) &
             (segment == segment[future]))
    train = valid & (target_time < split)
    test = valid & (time - width >= split)
    if train.sum() < 2 or test.sum() < 2:
        raise ValueError("insufficient observations for the causal 100 ms OFI forecast")
    change = mid[future] - mid
    slope, intercept = linear_fit(trailing_ofi[train], change[train])
    forecast = intercept + slope * trailing_ofi
    return forecast, {
        "train_samples": int(train.sum()), "test_samples": int(test.sum()),
        "fit_price4_per_share": slope, "fit_intercept_price4": intercept,
        "mid_rmse_ticks": float(np.sqrt(np.mean((change[test] / tick) ** 2))),
        "ofi_rmse_ticks": float(np.sqrt(np.mean(((change[test] - forecast[test]) / tick) ** 2))),
    }


def train_variance(time, segment, end, mid, split):
    grid = np.arange((time[0] // SECOND + 1) * SECOND, split, SECOND)
    sampled = np.searchsorted(time, grid, side="right") - 1
    valid = (sampled >= 0) & (grid <= time[end[sampled]])
    pairs = valid[:-1] & valid[1:] & (segment[sampled[:-1]] == segment[sampled[1:]])
    changes_usd = np.diff(mid[sampled])[pairs] / 10_000
    if len(changes_usd) < 2:
        raise ValueError("insufficient one-second training returns to estimate variance")
    return float(np.var(changes_usd, ddof=1)), len(changes_usd)


def build_research(path, output, fraction, tick):
    record, time, segment, bid, bid_size, ask, ask_size = load_bbo(path)
    split = int(time[0]) + int((int(time[-1]) - int(time[0])) * fraction)
    mid = (bid + ask) / 2
    state = state_index(bid, bid_size, ask, ask_size, tick)
    weighted = bid + (ask - bid) * (bid_size / (bid_size.astype(float) + ask_size))
    start, end = segment_bounds(segment)
    flow = order_flow_imbalance(segment, bid, bid_size, ask, ask_size)
    cumulative = np.r_[0, np.cumsum(flow)]
    buckets, impact = ofi_buckets(time, segment, end, mid, cumulative, split, tick)
    ofi_shift, forecast_report = forecast_ofi(time, segment, start, end, mid, cumulative, split, tick)
    change = ((np.diff(segment) != 0) | (np.diff(bid) != 0) | (np.diff(ask) != 0) |
              (np.diff(bid_size) != 0) | (np.diff(ask_size) != 0))
    changed = np.flatnonzero(np.r_[True, change])
    left, right = changed[:-1], changed[1:]
    train = (time[right] < split) & (segment[left] == segment[right])
    markov, supported = fit_markov(state[left[train]], state[right[train]], mid[right[train]] - mid[left[train]])
    prediction = markov_metrics(changed, time, segment, mid, weighted, state, markov, split, tick)
    variance, returns_count = train_variance(time, segment, end, mid, split)

    # Keep every held-out valid snapshot for exact archive-record lookup. Any
    # feature that would straddle a break in the export is suppressed.
    test = time >= split
    flow_ready = time[start] <= time - WINDOWS_NS[0]
    flow_adjustment = np.where(flow_ready, np.clip(ofi_shift, -tick, tick), 0)
    fair = np.clip(mid + markov[1][state] + flow_adjustment, bid, ask)
    signals = pl.DataFrame({
        "record": record[test], "timestamp_ns": time[test], "bid_price4": bid[test],
        "ask_price4": ask[test], "fair_price4": fair[test],
        "variance_usd2_per_s": np.full(int(test.sum()), variance),
    })
    report = {
        "bbo_rows": len(time), "bbo_changes_including_segment_starts": len(changed),
        "segments": int(np.count_nonzero(np.r_[True, np.diff(segment) != 0])),
        "train_fraction_of_elapsed_time": fraction, "test_start_ns": split,
        "training_rows": int((~test).sum()), "signal_rows": int(test.sum()),
        "tick_price4": tick, "training_mid_variance_usd2_per_s": variance,
        "variance_samples": returns_count, "ofi_impact": impact, "ofi_forecast_100ms": forecast_report,
        "markov": {"imbalance_bins": IMBALANCE_BINS, "spread_bins": SPREAD_BINS,
                   "supported_states": int(supported.sum()), "training_pairs": int(train.sum()),
                   "test_row_state_coverage": float(supported[state[test]].mean()),
                   "offsets_price4": {step: values.tolist() for step, values in markov.items()},
                   "held_out": prediction},
    }
    output.mkdir(parents=True, exist_ok=True)
    signals.write_csv(output / "signals.csv")
    buckets.write_csv(output / "ofi_buckets.csv")
    with (output / "report.json").open("w") as stream:
        json.dump(report, stream, indent=2, allow_nan=False)
        stream.write("\n")
    print(json.dumps({key: val for key, val in report.items() if key != "markov"} | {
        "markov_supported_states": report["markov"]["supported_states"],
        "markov_held_out": prediction,
    }, sort_keys=True))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bbo", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--train-fraction", type=float, default=0.6)
    parser.add_argument("--tick-price4", type=int, default=100)
    args = parser.parse_args()
    if not 0 < args.train_fraction < 1 or not 0 < args.tick_price4 <= np.iinfo(np.uint32).max:
        parser.error("train fraction must be in (0, 1) and tick must be a positive Price(4) integer")
    try:
        build_research(args.bbo, args.output, args.train_fraction, args.tick_price4)
    except (ValueError, OSError, pl.exceptions.PolarsError, np.linalg.LinAlgError) as exc:
        parser.exit(1, f"research pipeline: {exc}\n")


if __name__ == "__main__":
    main()
