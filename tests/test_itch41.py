"""Exercise the historical decoder and event comparator with hand-authored wire bytes."""

import gzip
from pathlib import Path
import struct
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from verify_lobster_itch41 import Comparison, END_NS, START_NS, reference_rows, run, time_ns


REPLAY = Path(sys.argv.pop(1)).resolve()
BUY_ID = 0xFA0000123456789A
SELL_ID = 0xAABBCCDD00112233
NEW_ID = BUY_ID + 1
BUY = 5_853_311
SELL = 5_853_500


def ticker(symbol):
    return symbol.encode().ljust(8, b" ")


def record(kind, values, body=b""):
    payload = kind.encode() + struct.pack(">I", values) + body
    return struct.pack(">H", len(payload)) + payload


def directory(symbol):
    return record("R", 0, ticker(symbol) + b"QN" + struct.pack(">I", 100) + b"N")


def add(nanos, order_id, side, shares, symbol, price, mpid=b""):
    kind = "F" if mpid else "A"
    return record(kind, nanos, struct.pack(">QcI8sI", order_id, side, shares, ticker(symbol), price)
                  + mpid)


def orderbook(ask, ask_size, bid, bid_size):
    return f"{ask},{ask_size},{bid},{bid_size}" + ",9999999999,0,-9999999999,0" * 49


class Itch41Test(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.archive = Path(temporary.name) / "example.txt.gz"
        self.prefix = b"".join((
            record("T", 34_199), record("S", 0, b"O"),
            directory("AAPL"), directory("MSFT"), directory("SPY"), directory("IWM"),
            add(2, BUY_ID, b"B", 100, "AAPL", BUY),
            add(2, SELL_ID, b"S", 80, "AAPL", SELL, b"ABCD"),
            add(2, 18, b"B", 50, "MSFT", 310400),
            add(2, 22, b"B", 3, "IWM", 802000),
            record("T", 34_200),
        ))
        self.execution = record("C", 2, struct.pack(">QIQcI", BUY_ID, 20, 98, b"N", BUY - 2))
        self.tape = b"".join((
            self.execution,
            record("E", 2, struct.pack(">QIQ", 22, 1, 99)),
            record("U", 2, struct.pack(">QQII", BUY_ID, NEW_ID, 70, BUY + 9)),
            record("P", 3, struct.pack(">QcI8sIQ", 0, b"S", 88, ticker("AAPL"), SELL, 100)),
            record("X", 4, struct.pack(">QI", NEW_ID, 30)),
            record("D", 5, struct.pack(">Q", SELL_ID)),
            record("E", 5, struct.pack(">QIQ", NEW_ID, 40, 101)),
            record("X", 6, struct.pack(">QI", 18, 10)),
            add(7, 99, b"S", 9, "SPY", 1_336_000),
            record("T", 57_600), record("S", 0, b"M"), record("S", 5, b"C"),
        ))

    def comparisons(self, wrong_price=False, omit_first_replace=False):
        aapl = [
            (f"34200.000000002004,4,{BUY_ID},20,{BUY},1", orderbook(SELL, 80, BUY, 80)),
            (f"34200.000000002,3,{BUY_ID},80,{BUY},1", orderbook(SELL, 80, -9999999999, 0)),
            (f"34200.000000002,1,{NEW_ID},70,{BUY+9},1", orderbook(SELL, 80, BUY+9, 70)),
            (f"34200.000000003,5,0,88,{SELL},-1", orderbook(SELL, 80, BUY+9, 70)),
            (f"34200.000000004,2,{NEW_ID},30,{BUY+9},1", orderbook(SELL, 80, BUY+9, 40)),
            (f"34200.000000005,3,{SELL_ID},80,{SELL},-1",
             orderbook(9999999999, 0, BUY+9+wrong_price, 40)),
            (f"34200.000000005,4,{NEW_ID},40,{BUY+9},1", orderbook(9999999999, 0, -9999999999, 0)),
        ]
        if omit_first_replace:
            del aapl[1]
        samples = {
            "AAPL": aapl,
            "MSFT": [("34200.000000006,2,18,10,310400,1", orderbook(9999999999, 0, 310400, 40))],
            "SPY": [("34200.000000007,1,99,9,1336000,-1", orderbook(1336000, 9, -9999999999, 0))],
        }
        return {
            symbol: Comparison(symbol, reference_rows(*zip(*rows)))
            for symbol, rows in samples.items()
        }

    def test_gzip_one_pass(self):
        self.archive.write_bytes(gzip.compress(self.prefix + self.tape + b"\x00\x00"))
        results = run(REPLAY, self.archive, self.comparisons())
        self.assertIn("matched_rows=7 type1=1 type2=1 type3=2 type4=2 type5=1", results[0])
        self.assertIn("symbol=MSFT date=2012-06-21 matched_rows=1", results[1])
        self.assertIn("symbol=SPY date=2012-06-21 matched_rows=1", results[2])

    def test_depth_and_unpaired_change_diagnostics(self):
        raw = self.archive.with_suffix("")
        raw.write_bytes(self.prefix + self.tape)
        with self.assertRaisesRegex(ValueError, r"AAPL: LOBSTER row 6, raw record \d+, bid L1"):
            run(REPLAY, raw, self.comparisons(wrong_price=True))
        with self.assertRaisesRegex(ValueError, r"AAPL: unpaired L1–L10 change"):
            run(REPLAY, raw, self.comparisons(omit_first_replace=True))

    def test_corrupt_gzip_rejected_even_after_all_rows_match(self):
        compressed = bytearray(gzip.compress(self.prefix + self.tape))
        compressed[-8] ^= 0x01  # gzip CRC, after the uncompressed feed.
        self.archive.write_bytes(compressed)
        with self.assertRaisesRegex(ValueError, "gzip decompression or integrity check failed"):
            run(REPLAY, self.archive, self.comparisons())

    def test_malformed_archive_rejected(self):
        bad_archives = (
            record("S", 0, b"O"),                       # No seconds record.
            self.prefix + self.execution[:-1],         # Truncated BinaryFILE payload.
            self.prefix + record("A", 7, b"short"),    # Wrong ITCH record length.
            self.prefix + record("J", 7),               # Unrecognized type.
            self.prefix + record("S", 1_000_000_000, b"C"),
            self.prefix + record("T", 34_199),         # Reversed seconds.
            self.prefix + self.tape[:-8],               # Missing or truncated closing event.
            self.prefix + self.tape + record("T", 57_601),
            self.prefix + b"\x00\x00",                 # Explicit footer alone is insufficient.
        )
        for payload in bad_archives:
            with self.subTest(payload=payload[-20:].hex()):
                result = subprocess.run(
                    [REPLAY, "-", str(START_NS), str(END_NS), "AAPL", "MSFT", "SPY"],
                    input=payload, capture_output=True,
                )
                self.assertNotEqual(result.returncode, 0, result.stdout)

    def test_l10_is_checked_and_deeper_events_can_be_skipped(self):
        rows = [
            (1, (START_NS, 1, 10, 100, BUY, 1), (0,) * 39 + (5,)),
            (2, (START_NS + 2, 2, 11, 1, BUY - 3, 1), (0,) * 39 + (4,)),
        ]
        comparison = Comparison("AAPL", rows)
        comparison.update(11, rows[0][1], rows[0][2])
        comparison.update(12, (START_NS + 1, 3, 12, 50, BUY - 9, 1), rows[0][2])
        with self.assertRaisesRegex(ValueError, "bid L10"):
            comparison.update(13, rows[1][1], rows[0][2])
        comparison.update(13, rows[1][1], rows[1][2])
        self.assertIn("matched_rows=2", comparison.finish())

    def test_timestamp_rounding(self):
        self.assertEqual(time_ns("34397.878728270996"), 34_397_878_728_271)
        self.assertEqual(time_ns("35821.088778456004"), 35_821_088_778_456)


if __name__ == "__main__":
    unittest.main()
