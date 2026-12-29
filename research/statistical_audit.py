"""Chronological Nasdaq strategy audit with interval purging, embargoes and fill markouts."""

import argparse
import csv
from dataclasses import dataclass
from datetime import date
from itertools import product
import json
import math
from pathlib import Path
import subprocess

import numpy as np
import polars as pl

from audit_metrics import (Ledger, MARKOUTS_NS, Markout, deflated_sharpes,
                           fill_markouts, training_masks)
from microstructure import (IMBALANCE_BINS, SECOND, SPREAD_BINS, load_bbo, markov_counts,
                            order_flow_imbalance, segment_bounds, solve_markov, state_index)


DAY_NS = 86_400 * SECOND
FIRST_START = (10 * 3600 + 30 * 60) * SECOND
BREAK = (13 * 3600 + 30 * 60) * SECOND
CLOSE = 16 * 3600 * SECOND
TICK = 100
CAPITAL = 250_000
LATENCY_NS = 10_000
MAKER_BPS = 0.2
INVENTORY_LIMIT = 500
QUOTE_SIZE = 100


@dataclass(frozen=True)
class Trial:
    fair: str
    gamma: float
    kappa: int

    @property
    def name(self):
        return f"{self.fair}-g{self.gamma:g}-k{self.kappa}"

    def describe(self):
        return {"trial": self.name, "fair_value": self.fair, "gamma": self.gamma,
                "kappa": self.kappa, "risk_horizon_s": 5, "tick_price4": TICK,
                "quote_interval_ns": 10_000_000, "feed_latency_ns": LATENCY_NS,
                "order_latency_ns": LATENCY_NS, "quote_size": QUOTE_SIZE,
                "inventory_limit": INVENTORY_LIMIT, "maker_rebate_bps": MAKER_BPS,
                "taker_fee_bps": 0.3, "crossing": "reject"}


TRIALS = tuple(Trial(*params) for params in product(("mid", "signal"), (0.001, 0.003), (120, 180)))


@dataclass
class Labels:
    start: np.ndarray
    end: np.ndarray
    x: np.ndarray
    y: np.ndarray
    target_state: np.ndarray | None = None


class Session:
    def __init__(self, csv_path):
        self.day = date.fromisoformat(csv_path.stem)
        self.binary = csv_path.with_suffix(".itch")
        self.record, self.time, self.segment, self.bid, bid_size, self.ask, ask_size = load_bbo(csv_path)
        self.mid = (self.bid + self.ask) / 2
        self.state = state_index(self.bid, bid_size, self.ask, ask_size, TICK)
        start, self.end = segment_bounds(self.segment)
        width = MARKOUTS_NS[0]
        trailing_time = self.time - width
        cumulative = np.r_[0, np.cumsum(order_flow_imbalance(
            self.segment, self.bid, bid_size, self.ask, ask_size))]
        trailing_start = np.maximum(start, np.searchsorted(self.time, trailing_time, side="right"))
        self.trailing = cumulative[1:] - cumulative[trailing_start]
        self.flow_ready = self.time[start] <= trailing_time
        target = self.time + width
        future = np.searchsorted(self.time, target, side="right") - 1
        valid = self.flow_ready & (target <= self.time[self.end])
        self.ofi = Labels(trailing_time[valid], target[valid], self.trailing[valid],
                          self.mid[future[valid]] - self.mid[valid])

        changed = np.flatnonzero(np.r_[True, (
            (np.diff(self.segment) != 0) | (np.diff(self.bid) != 0) | (np.diff(self.ask) != 0) |
            (np.diff(bid_size) != 0) | (np.diff(ask_size) != 0))])
        before, after = changed[:-1], changed[1:]
        within = self.segment[before] == self.segment[after]
        left, right = before[within], after[within]
        self.markov = Labels(self.time[left], self.time[right], self.state[left],
                             self.mid[right] - self.mid[left], self.state[right])

        grid = np.arange((self.time[0] // SECOND + 1) * SECOND, self.time[-1] + 1, SECOND)
        sampled = np.searchsorted(self.time, grid, side="right") - 1
        valid = grid <= self.time[self.end[sampled]]
        pairs = valid[:-1] & valid[1:] & (self.segment[sampled[:-1]] == self.segment[sampled[1:]])
        prev = sampled[:-1][pairs]
        curr = sampled[1:][pairs]
        self.variance = Labels(self.time[prev], grid[1:][pairs],
                               (self.mid[curr] - self.mid[prev]) / 10_000, np.empty(0))

    def write_signals(self, model, start, end, path):
        test = (self.time >= start) & (self.time < end)
        ready = self.flow_ready[test] & (self.time[test] >= start + MARKOUTS_NS[0])
        flow = model["ofi_intercept"] + model["ofi_slope"] * self.trailing[test]
        shift = model["offset"][self.state[test]] + np.where(ready, np.clip(flow, -TICK, TICK), 0)
        if not test.any():
            raise ValueError(f"{self.day} has no usable snapshots in the test window")
        fair = np.clip(self.mid[test] + shift, self.bid[test], self.ask[test])
        pl.DataFrame({
            "record": self.record[test], "timestamp_ns": self.time[test],
            "bid_price4": self.bid[test], "ask_price4": self.ask[test], "fair_price4": fair,
            "variance_usd2_per_s": np.full(int(test.sum()), model["variance"]),
        }).write_csv(path)


def fit_fold(sessions, day, cutoff, embargoes):
    size = IMBALANCE_BINS * SPREAD_BINS
    no_jump = np.zeros((size, size))
    post_jump = np.zeros_like(no_jump)
    immediate = np.zeros(size)
    ofi_x = ofi_y = ofi_xx = ofi_xy = var_x = var_xx = 0.0
    counts = {name: {"train": 0, "purged": 0, "embargoed": 0}
              for name in ("ofi", "markov", "variance")}
    for session in sessions:
        if session.day > day:
            break
        limit = cutoff if session.day == day else DAY_NS
        blackout = embargoes.get(session.day, ())
        for name, count in counts.items():
            labels = getattr(session, name)
            kept, purged, excluded = training_masks(labels.start, labels.end, limit, blackout)
            count["train"] += int(kept.sum())
            count["purged"] += int(purged.sum())
            count["embargoed"] += int(excluded.sum())
            x = labels.x[kept]
            if name == "markov":
                q, r, reward = markov_counts(x, labels.target_state[kept], labels.y[kept])
                no_jump += q
                post_jump += r
                immediate += reward
            elif name == "ofi":
                x = x.astype(float)
                y = labels.y[kept]
                ofi_x += float(x.sum())
                ofi_y += float(y.sum())
                ofi_xx += float(x @ x)
                ofi_xy += float(x @ y)
            else:
                var_x += float(x.sum())
                var_xx += float(x @ x)
    ofi_n = counts["ofi"]["train"]
    var_n = counts["variance"]["train"]
    if min(ofi_n, var_n) < 2:
        raise ValueError(f"{day} has insufficient strictly prior training observations")
    denominator = ofi_xx - ofi_x * ofi_x / ofi_n
    if denominator <= 0:
        raise ValueError(f"{day} training OFI is constant")
    slope = (ofi_xy - ofi_x * ofi_y / ofi_n) / denominator
    var = max(0.0, (var_xx - var_x * var_x / var_n) / (var_n - 1))
    offsets, supported = solve_markov(no_jump, post_jump, immediate)
    return {"offset": offsets[1], "variance": var, "ofi_slope": slope,
            "ofi_intercept": (ofi_y - slope * ofi_x) / ofi_n,
            "supported_states": int(supported.sum()), "labels": counts}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def audit_replay(session, fold, trial, start, end, path, summary):
    ledger = Ledger()
    records, times, sides, prices, sizes, fees = [], [], [], [], [], []
    midpoint = float(summary["mark_usd"]) * 10_000
    candidates = (session.time >= start) & (session.time < end)
    expected_mid = session.mid[np.flatnonzero(candidates)[-1]]
    require(math.isclose(midpoint, expected_mid, rel_tol=0, abs_tol=1e-6),
            "terminal mark does not match the last eligible BBO")
    with path.open() as stream:
        for row in csv.DictReader(stream):
            source, signal, arrival, when = (int(row[k]) for k in ("record", "signal_ns", "arrival_ns", "fill_ns"))
            require(start <= signal < arrival < when < end and arrival - signal == 2 * LATENCY_NS,
                    "fill violates the fold or latency bounds")
            require(row["liquidity"] == "maker" and row["side"] in ("buy", "sell"),
                    "unexpected fill side or liquidity in a post-only trial")
            side = 1 if row["side"] == "buy" else -1
            price, shares, fee = int(row["price4"]), int(row["shares"]), float(row["signed_fee_usd"])
            require(price > 0 and 0 < shares <= QUOTE_SIZE and
                    math.isclose(fee, -MAKER_BPS * price * shares / 100_000_000,
                                 rel_tol=0, abs_tol=1e-12), "fill size, price or fee is inconsistent")
            ledger.fill(side, price, shares)
            require(ledger.inventory == int(row["inventory"]) and abs(ledger.inventory) <= INVENTORY_LIMIT,
                    "fill inventory is inconsistent with the ledger")
            require(not times or when >= times[-1], "fills are out of chronological order")
            records.append(source)
            times.append(when)
            sides.append(side)
            prices.append(price)
            sizes.append(shares)
            fees.append(fee)
    require(len(records) == int(summary["maker_fills"]) and
            sum(sizes) == int(summary["maker_shares"]) and ledger.inventory == int(summary["inventory"]),
            "fill log disagrees with replay totals")
    realized, unrealized = ledger.mark(expected_mid)
    paid = math.fsum(fees)
    net = realized + unrealized - paid
    require(math.isclose(net, float(summary["net_marked_pnl_usd"]), rel_tol=0, abs_tol=2e-6),
            "independently marked net PnL disagrees with replay")
    markouts = fill_markouts(session.record, session.time, session.segment, session.end, session.mid,
                             np.asarray(records, dtype=np.int64), np.asarray(times, dtype=np.int64),
                             np.asarray(sides, dtype=np.int64), np.asarray(prices, dtype=np.int64),
                             np.asarray(sizes, dtype=np.int64), np.asarray(fees), end)
    row = {"date": session.day.isoformat(), "fold": fold, "start_ns": start, "end_ns": end,
           "trial": trial.name, "fills": len(records), "shares": sum(sizes),
           "ending_inventory": ledger.inventory, "end_mark_usd": expected_mid / 10_000,
           "realized_usd": realized, "unrealized_usd": unrealized, "fees_paid_usd": paid,
           "net_usd": net}
    for horizon, markout in markouts.items():
        for name, value in markout.aggregate().items():
            row[f"{horizon}ns_{name}"] = value
    return row, markouts


def simulate_fold(engine, symbol, session, fold, start, end, model, output):
    working = output / session.day.isoformat() / f"fold-{fold}"
    working.mkdir(parents=True, exist_ok=True)
    signals = working / "signals.csv"
    session.write_signals(model, start, end, signals)
    for trial in TRIALS:
        log = working / f"{trial.name}.csv"
        with log.open("w") as stream:
            run = subprocess.run([
                str(engine), "simulate-itch", str(session.binary), "--symbol", symbol,
                "--signals", str(signals), "--fair-value", trial.fair,
                "--window-start-ns", str(start), "--window-end-ns", str(end),
                "--gamma", str(trial.gamma), "--kappa", str(trial.kappa),
                "--risk-horizon-s", "5", "--tick-price4", str(TICK),
                "--quote-interval-ns", "10000000", "--feed-latency-ns", str(LATENCY_NS),
                "--order-latency-ns", str(LATENCY_NS), "--inventory-limit", str(INVENTORY_LIMIT),
                "--quote-size", str(QUOTE_SIZE), "--crossing", "reject",
                "--maker-rebate-bps", str(MAKER_BPS), "--taker-fee-bps", "0.3", "--fills-csv",
            ], stdout=stream, stderr=subprocess.PIPE, text=True)
        (working / f"{trial.name}.log").write_text(run.stderr)
        require(run.returncode == 0, f"{session.day} fold {fold} {trial.name}: {run.stderr.strip()}")
        summary_line = next(line for line in run.stderr.splitlines() if line.startswith("itch_simulation "))
        summary = dict(item.split("=", 1) for item in summary_line.split()[1:])
        yield trial, *audit_replay(session, fold, trial, start, end, log, summary)


def write_csv(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")


def run_audit(engine, directory, output, symbol, embargo_seconds, warmup):
    sources = sorted(directory.glob("????-??-??.csv"))
    if len(sources) < warmup + 4:
        raise ValueError("provide at least four held-out sessions after the training warm-up")
    sessions = [Session(path) for path in sources]
    output.mkdir(parents=True, exist_ok=True)
    write_json(output / "trials.json", [trial.describe() for trial in TRIALS])
    embargo_ns = embargo_seconds * SECOND
    embargoes = {}
    fold_log, summaries, daily = [], [], []
    totals = {trial.name: {h: Markout() for h in MARKOUTS_NS} for trial in TRIALS}
    for session in sessions[warmup:]:
        running_pnl = {trial.name: 0.0 for trial in TRIALS}
        blackouts = embargoes.setdefault(session.day, [])
        for fold, (start, end) in enumerate(((FIRST_START, BREAK), (BREAK + embargo_ns, CLOSE)), 1):
            model = fit_fold(sessions, session.day, start, embargoes)
            diagnostics = {"date": session.day.isoformat(), "fold": fold, "start_ns": start, "end_ns": end,
                           "labels": model["labels"], "supported_markov_states": model["supported_states"],
                           "variance_usd2_per_s": model["variance"],
                           "ofi_slope_price4_per_share": model["ofi_slope"]}
            print(json.dumps(diagnostics), flush=True)
            fold_log.append(diagnostics)
            for trial, summary, markouts in simulate_fold(
                    engine, symbol, session, fold, start, end, model, output):
                running_pnl[trial.name] += summary["net_usd"]
                summaries.append(summary)
                for horizon, values in markouts.items():
                    total = totals[trial.name][horizon]
                    total.fills += values.fills
                    total.shares += values.shares
                    total.sum_gross_price4 += values.sum_gross_price4
                    total.sum_mid_move_price4 += values.sum_mid_move_price4
                    total.fee_usd += values.fee_usd
            blackouts.append((end, end + embargo_ns))
        daily.append({"date": session.day.isoformat(), **running_pnl})

    returns = np.array([[day[trial.name] / CAPITAL for day in daily] for trial in TRIALS])
    scores, dsr = deflated_sharpes(returns)
    ranking = [{
        **trial.describe(), **score, "total_net_usd": float(returns[index].sum() * CAPITAL),
        "fills": sum(row["fills"] for row in summaries if row["trial"] == trial.name),
        "shares": sum(row["shares"] for row in summaries if row["trial"] == trial.name),
        "realized_usd": math.fsum(row["realized_usd"] for row in summaries if row["trial"] == trial.name),
        "unrealized_usd": math.fsum(row["unrealized_usd"] for row in summaries if row["trial"] == trial.name),
        "fees_paid_usd": math.fsum(row["fees_paid_usd"] for row in summaries if row["trial"] == trial.name),
        "markouts": {str(horizon): markout.aggregate() for horizon, markout in totals[trial.name].items()},
    } for index, (trial, score) in enumerate(zip(TRIALS, scores, strict=True))]
    ranking.sort(key=lambda row: row.get("sharpe_per_session", -math.inf), reverse=True)

    report = {"symbol": symbol, "sessions": [s.day.isoformat() for s in sessions],
              "warmup_sessions": warmup, "test_folds": len(fold_log),
              "embargo_seconds": embargo_seconds, "capital_usd": CAPITAL,
              "dsr": dsr, "fold_training": fold_log, "ranking": ranking}
    write_csv(output / "folds.csv", summaries)
    write_csv(output / "daily_pnl.csv", daily)
    write_json(output / "report.json", report)
    print(json.dumps({"dsr": dsr, "ranking": ranking}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", type=Path, required=True)
    parser.add_argument("--sessions", type=Path, required=True, help="directory with dated .itch and BBO .csv pairs")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--symbol", default="AAPL")
    parser.add_argument("--embargo-seconds", type=int, default=60)
    parser.add_argument("--warmup", type=int, default=2)
    args = parser.parse_args()
    if not 0 < args.embargo_seconds < (CLOSE - BREAK) // SECOND or args.warmup < 1:
        parser.error("use at least one warm-up session and a positive embargo shorter than the afternoon window")
    try:
        run_audit(args.engine.resolve(), args.sessions, args.output, args.symbol,
                  args.embargo_seconds, args.warmup)
    except (OSError, ValueError, np.linalg.LinAlgError, pl.exceptions.PolarsError) as exc:
        parser.exit(1, f"statistical audit: {exc}\n")


if __name__ == "__main__":
    main()
