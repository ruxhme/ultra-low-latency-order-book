"""Compare a June 21, 2012 raw Nasdaq ITCH 4.1 archive to the public LOBSTER L50 samples."""

import argparse
from collections import Counter
from contextlib import ExitStack
import csv
import io
from itertools import zip_longest
from pathlib import Path
import re
import subprocess
import zipfile

from verify_lobster_samples import CHECKSUMS, DATE, WINDOW, verified_archive

START_NS = 34_200_000_000_000
END_NS = 37_800_000_000_000
DUMMY_PRICE = 9_999_999_999
DECIMAL_TIME = re.compile(r"([0-9]{1,5})\.([0-9]{1,14})")
DEPTH_FIELDS = 40


def time_ns(text):
    match = DECIMAL_TIME.fullmatch(text)
    if not match or int(match[1]) >= 86_400:
        raise ValueError(f"invalid LOBSTER timestamp {text!r}")
    # Some public sample timestamps have decimal export artifacts below 1 ns.
    fraction = int(match[2].ljust(14, "0"))
    return int(match[1]) * 1_000_000_000 + (fraction + 50_000) // 100_000


def reference_rows(messages, snapshots):
    previous_time = START_NS
    for row, (message, snapshot) in enumerate(
        zip_longest(csv.reader(messages), csv.reader(snapshots)), start=1
    ):
        if not message or len(message) != 6 or not snapshot or len(snapshot) != 200:
            raise ValueError(f"invalid L50 message/orderbook pair at row {row}")
        time = time_ns(message[0])
        kind, order_id, quantity, price, side = map(int, message[1:])
        if not previous_time <= time < END_NS or not 1 <= kind <= 5 or side not in (-1, 1):
            raise ValueError(f"L50 row {row} outside the supported event types or sample window")
        if quantity <= 0 or price <= 0 or (order_id == 0) != (kind == 5):
            raise ValueError(f"invalid L50 event at row {row}")
        previous_time = time
        depth = tuple(map(int, snapshot[:DEPTH_FIELDS]))
        # LOBSTER uses +dummy asks / -dummy bids. The replay uses zero on both sides.
        depth = tuple(
            0 if index % 2 == 0 and abs(value) == DUMMY_PRICE else value
            for index, value in enumerate(depth)
        )
        yield row, (time, kind, order_id, quantity, price, side), depth


def describe_depth(depth, index):
    return depth[index - index % 2 : index - index % 2 + 2]


class Comparison:
    def __init__(self, symbol, references):
        self.symbol = symbol
        self.references = iter(references)
        self.next = next(self.references, None)
        if self.next is None:
            raise ValueError(f"{symbol}: empty LOBSTER sample")
        self.previous_depth = None
        self.counts = Counter()
        self.previous_time = START_NS

    def update(self, record, key, depth):
        if self.next is None:
            return
        row, expected_key, expected_depth = self.next
        if key[0] < self.previous_time:
            raise ValueError(f"{self.symbol}: raw timestamps out of order at record {record}")
        self.previous_time = key[0]
        if key == expected_key:
            if depth != expected_depth:
                index = next(i for i in range(DEPTH_FIELDS) if depth[i] != expected_depth[i])
                rank, side = index // 4 + 1, "ask" if index % 4 < 2 else "bid"
                raise ValueError(
                    f"{self.symbol}: LOBSTER row {row}, raw record {record}, {side} L{rank}: "
                    f"raw price/size {describe_depth(depth, index)}, "
                    f"expected {describe_depth(expected_depth, index)}"
                )
            self.counts[key[1]] += 1
            self.previous_depth = depth
            self.next = next(self.references, None)
        elif key[0] > expected_key[0]:
            raise ValueError(
                f"{self.symbol}: missed LOBSTER row {row} {expected_key} "
                f"before raw record {record} {key}"
            )
        elif self.previous_depth is not None and depth != self.previous_depth:
            raise ValueError(
                f"{self.symbol}: unpaired L1–L10 change at raw record {record} {key}, "
                f"next LOBSTER row {row} {expected_key}"
            )

    def finish(self):
        if self.next is not None:
            raise ValueError(f"{self.symbol}: archive ended with LOBSTER row {self.next[0]} unmatched")
        return (
            f"symbol={self.symbol} date={DATE} matched_rows={sum(self.counts.values())} "
            + " ".join(f"type{kind}={self.counts[kind]}" for kind in range(1, 6))
            + " depth_levels_checked=10"
        )


def compare(raw, comparisons):
    for line in csv.reader(raw):
        if len(line) != DEPTH_FIELDS + 8 or line[0] not in comparisons:
            raise ValueError("unexpected ITCH 4.1 replay output")
        record, *data = map(int, line[1:])
        comparisons[line[0]].update(record, tuple(data[:6]), tuple(data[6:]))
    return [comparison.finish() for comparison in comparisons.values()]


def run(replay, archive, comparisons):
    with ExitStack() as stack:
        command = [str(replay), str(archive), str(START_NS), str(END_NS), *comparisons]
        decoder_input = None
        inflater = None
        if archive.suffix == ".gz":
            inflater = stack.enter_context(subprocess.Popen(
                ["gzip", "-dc", str(archive)], stdout=subprocess.PIPE
            ))
            decoder_input = inflater.stdout
            command[1] = "-"
        decoder = stack.enter_context(subprocess.Popen(
            command, stdin=decoder_input, stdout=subprocess.PIPE, text=True
        ))
        if decoder_input is not None:
            decoder_input.close()
        try:
            result = compare(decoder.stdout, comparisons)
            if decoder.wait() != 0:
                raise ValueError("ITCH 4.1 replay failed")
            if inflater is not None and inflater.wait() != 0:
                raise ValueError("gzip decompression or integrity check failed")
        except BaseException:
            for child in (decoder, inflater):
                if child is not None and child.poll() is None:
                    child.terminate()
            raise
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, help="authorized S062112-v41.txt.gz or BinaryFILE")
    parser.add_argument("--replay", type=Path, default=Path("build/hft_itch41_replay"))
    parser.add_argument("--cache", type=Path, default=Path("build/lobster"))
    args = parser.parse_args()
    try:
        archive = args.archive.resolve(strict=True)
        if not archive.is_file():
            raise ValueError(f"{archive} is not a file")
        args.cache.mkdir(parents=True, exist_ok=True)
        with ExitStack() as stack:
            comparisons = {}
            for symbol in CHECKSUMS:
                sample = stack.enter_context(zipfile.ZipFile(verified_archive(args.cache, symbol, 50)))
                inputs = [
                    stack.enter_context(io.TextIOWrapper(
                        sample.open(f"{symbol}_{DATE}_{WINDOW}_{kind}_50.csv"), newline=""
                    )) for kind in ("message", "orderbook")
                ]
                comparisons[symbol] = Comparison(symbol, reference_rows(*inputs))
            for result in run(args.replay.resolve(), archive, comparisons):
                print(result)
    except (OSError, ValueError, KeyError, zipfile.BadZipFile) as error:
        parser.exit(1, f"LOBSTER/ITCH 4.1 comparison: {error}\n")


if __name__ == "__main__":
    main()
