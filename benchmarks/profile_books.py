"""Run a controlled four-cell Linux book profile and export counters and flame graphs."""

import argparse
import csv
from itertools import product
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile


CASES = tuple(product(("slab", "stl"), ("base", "hugetlb")))
EVENT_DEVICES = Path("/sys/bus/event_source/devices")


def fields(line):
    return dict(item.split("=", 1) for item in line.split()[1:])


def run(args, stdout=None):
    return subprocess.run(args, stdout=subprocess.PIPE if stdout is None else stdout,
                          stderr=subprocess.PIPE, text=True, check=True, timeout=240).stdout


def benchmark(binary, case, mode, iterations, cpu, paths=None):
    args = [str(binary), *case, mode, "--orders", "1000000", "--iterations", str(iterations), "--cpu", str(cpu)]
    if paths:
        args.extend(("--perf-control", f"{paths[0]},{paths[1]}"))
    return args


def report(output):
    lines = output.splitlines()
    summary = fields(next(line for line in lines if line.startswith("book_profile ")))
    latencies = [fields(line) for line in lines if line.startswith("latency ")]
    clock = next((fields(line) for line in lines if line.startswith("latency_clock ")), {})
    return summary, latencies, clock


def rotated(round_number):
    offset = round_number % len(CASES)
    return CASES[offset:] + CASES[:offset]


def arm_aliases(*names):
    for pmu in sorted(EVENT_DEVICES.glob("armv8_pmuv3*")):
        if all((pmu / "events" / name).is_file() for name in names):
            return tuple(f"{pmu.name}/{name}/u" for name in names)
    return None


def counter_groups():
    tlb = arm_aliases("l1d_tlb", "l1d_tlb_refill") or ("dTLB-loads:u", "dTLB-load-misses:u")
    llc = (arm_aliases("ll_cache", "ll_cache_miss") or arm_aliases("ll_cache_rd", "ll_cache_miss_rd")
           or ("LLC-loads:u", "LLC-load-misses:u"))
    groups = [
        ("cpu", ("cycles:u", "instructions:u"), ("ipc", False)),
        ("branch", ("branches:u", "branch-misses:u"), ("branch_miss_pct", True)),
        ("l1d", ("L1-dcache-loads:u", "L1-dcache-load-misses:u"), ("l1d_miss_pct", True)),
        ("dtlb", tlb, ("dtlb_refill_pct", True)),
        ("llc", llc, ("llc_miss_pct", True)),
        ("software", ("task-clock", "context-switches", "cpu-migrations", "page-faults"), None),
    ]
    # Arm may expose lower levels without an architected last-level alias.
    # Report them separately and retain the Linux LLC probe in its own rows.
    for name in ("l2d", "l3d"):
        events = arm_aliases(f"{name}_cache", f"{name}_cache_refill")
        if events:
            groups.append((name, events, (f"{name}_refill_pct", True)))
    return groups


def control_paths(directory):
    ctl, ack = directory / "ctl.fifo", directory / "ack.fifo"
    os.mkfifo(ctl)
    os.mkfifo(ack)
    return ctl, ack


def stat_case(binary, case, args, cpu, name, events, root):
    perf_csv = root / f"{name}.csv"
    with tempfile.TemporaryDirectory() as temp:
        paths = control_paths(Path(temp))
        control = f"fifo:{paths[0]},{paths[1]}"
        event_argument = ",".join(events)
        if name != "software":
            event_argument = "{" + event_argument + "}"
        output = run(["perf", "stat", "-x,", "--no-big-num", "-o", str(perf_csv),
                      "-D", "-1", "--control", control, "-e", event_argument, "--",
                      *benchmark(binary, case, "throughput", args.iterations, cpu, paths)])
    (root / f"{name}.out").write_text(output)
    summary, _, _ = report(output)
    rows = []
    with perf_csv.open() as stream:
        for row in csv.reader(stream):
            if len(row) < 5:
                continue
            value = row[0].strip()
            if value.startswith("<"):
                count = None
                status = value.strip("<>")
            else:
                try:
                    count = float(value)
                    status = "counted"
                except ValueError:
                    continue
            rows.append({"event": row[2], "count": count, "unit": row[1], "status": status,
                         "running_pct": float(row[4]), "commands": int(summary["commands"])})
    if len(rows) != len(events):
        raise ValueError(f"unexpected perf stat output for {case} / {name}: {rows}")
    return rows


def flame_case(binary, case, args, cpu, root, event):
    name = "-".join(case)
    data = root / f"{name}.data"
    with tempfile.TemporaryDirectory() as temp:
        paths = control_paths(Path(temp))
        control = f"fifo:{paths[0]},{paths[1]}"
        output = run(["perf", "record", "-q", "-o", str(data), "-D", "-1", "--control", control,
                      "-F", "499", "-e", event, "--call-graph", "fp", "--",
                      *benchmark(binary, case, "throughput", args.sample_iterations, cpu, paths)])
    (root / f"{name}.record.out").write_text(output)
    script = root / f"{name}.perf-script.txt"
    with script.open("w") as stream:
        run(["perf", "script", "-i", str(data)], stdout=stream)
    folded = root / f"{name}.folded"
    with folded.open("w") as stream:
        run(["perl", str(args.flamegraph / "stackcollapse-perf.pl"), str(script)], stdout=stream)
    stacks = folded.read_text().splitlines()
    # stackcollapse-perf.pl sums perf's event periods when they are present.
    weight = sum(int(line.rsplit(" ", 1)[1]) for line in stacks)
    trace = sum(int(line.rsplit(" ", 1)[1]) for line in stacks if "execute_trace" in line)
    if len(stacks) < 10 or weight == 0 or trace < weight * 0.85:
        raise ValueError(f"{name} profile has insufficient hot-loop weight ({trace}/{weight})")
    unit = "weighted cycles" if event == "cycles:u" else "weighted CPU ns"
    with (root / f"{name}.svg").open("w") as stream:
        run(["perl", str(args.flamegraph / "flamegraph.pl"), "--title",
             f"{case[0].upper()} book / {case[1]} / Linux perf {event}",
             "--countname", unit, "--minwidth", "0.35", str(folded)], stdout=stream)
    return {"event": event, "weight_unit": unit, "weight_total": weight, "hot_loop_weight": trace}


def write_csv(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def run_suite(args):
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=True)
    binary = args.binary.resolve()
    available = sorted(os.sched_getaffinity(0))
    cpu = args.cpu if args.cpu is not None else available[len(available) // 2]
    latency, throughputs, counters = [], [], []
    signature = None
    for repetition in range(args.latency_repetitions):
        for case in rotated(repetition):
            output = run(benchmark(binary, case, "latency", args.latency_iterations, cpu))
            summary, timings, clock = report(output)
            snapshot = (summary["live_orders"], summary["final_bid"], summary["final_ask"])
            if signature not in (None, snapshot):
                raise ValueError(f"book/page variants disagree on terminal snapshot: {snapshot}")
            signature = snapshot
            for row in timings:
                latency.append({"repeat": repetition + 1, **summary, **clock, **row})

    groups = counter_groups()
    metrics = []
    for repetition in range(args.counter_repetitions):
        for case in rotated(repetition):
            variant = {"book": case[0], "pages": case[1]}
            tagged = {"repeat": repetition + 1, **variant}
            output = run(benchmark(binary, case, "throughput", args.iterations, cpu))
            summary, _, _ = report(output)
            throughputs.append({"repeat": repetition + 1, **summary})
            directory = root / f"perf-{repetition + 1}-{'-'.join(case)}"
            directory.mkdir(exist_ok=True)
            for name, events, metric in groups:
                rows = stat_case(binary, case, args, cpu, name, events, directory)
                counters.extend({**tagged, "group": name, **row} for row in rows)
                if metric and all(row["count"] is not None and row["running_pct"] >= 99 for row in rows):
                    access, miss = (row["count"] for row in rows)
                    if access > 0:
                        metrics.append({**tagged, "name": metric[0], "value": (miss / access) *
                                        (100 if metric[1] else 1)})

    write_csv(root / "latency.csv", latency)
    write_csv(root / "throughput.csv", throughputs)
    write_csv(root / "counters.csv", counters)
    if metrics:
        write_csv(root / "rates.csv", metrics)
    print("Measured the latency, throughput and perf counter matrix", flush=True)

    rows = []
    for case in CASES:
        def selected(row):
            return (row["book"], row["pages"]) == case
        def latency_stats(op):
            data = [row for row in latency if selected(row) and row["operation"] == op]
            tail = [int(row["p99_99_ns"]) for row in data]
            return {
                "samples_per_trial": int(data[0]["samples"]),
                **{p: statistics.median(int(row[p]) for row in data)
                   for p in ("p50_ns", "p99_ns", "p99_9_ns", "p99_99_ns")},
                "p99_99_min_ns": min(tail), "p99_99_max_ns": max(tail),
            }

        backing = next(row for row in throughputs if selected(row))
        scores = {}
        for _, _, metric in groups:
            if metric:
                vals = [row["value"] for row in metrics if selected(row) and row["name"] == metric[0]]
                scores[metric[0]] = statistics.median(vals) if len(vals) == args.counter_repetitions else None
        for event in ("task-clock", "context-switches", "cpu-migrations", "page-faults"):
            values = [row["count"] for row in counters if selected(row) and row["event"] == event]
            scores[event] = statistics.median(values) if values and None not in values else None
        frequency = "cycles:u" if scores["ipc"] is not None else "cpu-clock:u"
        flame = flame_case(binary, case, args, cpu, root, frequency)
        rows.append({"book": case[0], "pages": case[1],
                     **{key: int(backing[key]) for key in ("kernel_page_kib", "arena_rss_kib",
                                                           "arena_anon_huge_kib", "arena_hugetlb_kib")},
                     "commands_per_s": statistics.median(float(row["commands_per_s"])
                                                         for row in throughputs if selected(row)),
                     "cancel": latency_stats("random_cancel"), "ioc": latency_stats("two_fill_ioc"),
                     "clock_pair_p50_ns": statistics.median(int(row["clock_pair_p50_ns"])
                                                            for row in latency if selected(row)),
                     "perf": scores, "flame": flame})
        print(f"{'-'.join(case)} recorded {flame['weight_total']} {flame['weight_unit']}", flush=True)

    result = {"cpu": cpu, "latency_trials": args.latency_repetitions, "counter_trials": args.counter_repetitions,
              "latency_iterations": args.latency_iterations, "throughput_iterations": args.iterations,
              "flame_iterations": args.sample_iterations, "groups": {name: events for name, events, _ in groups},
              "cases": rows}
    (root / "summary.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    print(json.dumps(result), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--flamegraph", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cpu", type=int)
    parser.add_argument("--iterations", type=int, default=4_000_000)
    parser.add_argument("--latency-iterations", type=int, default=5_000_000)
    parser.add_argument("--sample-iterations", type=int, default=18_000_000)
    parser.add_argument("--latency-repetitions", type=int, default=5)
    parser.add_argument("--counter-repetitions", type=int, default=3)
    args = parser.parse_args()
    if min(args.iterations, args.latency_iterations, args.sample_iterations,
           args.latency_repetitions, args.counter_repetitions) < 1:
        parser.error("iteration and repetition counts must be positive")
    try:
        run_suite(args)
    except subprocess.CalledProcessError as exc:
        parser.exit(1, f"profiling command failed: {exc.cmd}\n{exc.stdout or ''}{exc.stderr or ''}\n")
    except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
        parser.exit(1, f"profiling failed: {exc}\n")


if __name__ == "__main__":
    main()
