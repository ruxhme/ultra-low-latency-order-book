import csv
from collections import defaultdict
from decimal import Decimal
from pathlib import Path
import sys

capture, *paths = sys.argv[1:]
delays = dict(zip(paths, (10_000, 100_000, 1_000_000, 5_000_000, 5_000_000), strict=True))
by_record = defaultdict(list)
fills_by_case = {}
for path in paths:
    with open(path) as log:
        fills = list(csv.DictReader(log))
    assert fills
    fills_by_case[path] = fills
    inventory = 0
    previous_fill_ns = 0
    for fill in fills:
        for field in ("record", "signal_ns", "arrival_ns", "fill_ns", "public_order_id",
                      "priority_cutoff_record", "price4", "shares", "inventory"):
            fill[field] = int(fill[field])
        maker = fill["liquidity"] == "maker"
        bps = Decimal("-0.2") if maker else Decimal("0.3")
        exact = Decimal(fill["price4"] * fill["shares"]) * bps / 100_000_000
        assert abs(exact - Decimal(fill["signed_fee_usd"])) < Decimal("0.000000000001")
        assert fill["arrival_ns"] - fill["signal_ns"] == delays[path] * 2
        assert fill["fill_ns"] >= previous_fill_ns
        previous_fill_ns = fill["fill_ns"]
        inventory += fill["shares"] * (1 if fill["side"] == "buy" else -1)
        assert inventory == fill["inventory"] and abs(inventory) <= 500
        assert 0 < fill["shares"] <= 100
        by_record[fill["record"]].append(fill)

orders = {}
levels = defaultdict(dict)
hours = trading = False
timestamp = 0
maker_checked = taker_checked = 0
with open(capture) as events:
    for line in events:
        record, ns, kind, oid, replacement, amount, price, flag = line.rstrip().split("\t")
        record, ns, oid, replacement, amount, price = map(int, (record, ns, oid, replacement, amount, price))
        timestamp = max(timestamp, ns)
        maker_fills = [f for f in by_record.get(record, ()) if f["liquidity"] == "maker"]
        for fill in maker_fills:
            side, resting_price, _, added = orders[oid]
            cutoff = fill["priority_cutoff_record"]
            assert hours and trading and cutoff < record
            assert fill["fill_ns"] == timestamp and fill["arrival_ns"] < timestamp
            assert kind == "E" or (kind == "C" and flag == "Y" and price == resting_price)
            assert oid == fill["public_order_id"] and added > cutoff
            assert side == fill["side"] and resting_price == fill["price4"] and amount >= fill["shares"]
            assert all(order[3] > cutoff for order in levels[side, resting_price].values())
            maker_checked += 1

        if kind == "S":
            if flag == "Q":
                hours = True
            elif flag == "M":
                hours = False
        elif kind == "H":
            trading = flag == "T"
        elif kind in "AF":
            side = "buy" if flag == "B" else "sell"
            orders[oid] = levels[side, price][oid] = (side, price, amount, record)
        else:
            side, old_price, shares, added = orders[oid]
            if kind in "DU" or shares == amount:
                del orders[oid]
                del levels[side, old_price][oid]
                if not levels[side, old_price]:
                    del levels[side, old_price]
            else:
                orders[oid] = levels[side, old_price][oid] = (side, old_price, shares - amount, added)
            if kind == "U":
                orders[replacement] = levels[side, price][replacement] = (side, price, amount, record)

        for fill in by_record.pop(record, ()):
            if fill["liquidity"] == "maker":
                continue
            assert hours and trading and fill["public_order_id"] == 0
            assert fill["fill_ns"] == fill["arrival_ns"] >= timestamp
            assert fill["priority_cutoff_record"] == record
            contra = "sell" if fill["side"] == "buy" else "buy"
            choose_best = min if contra == "sell" else max
            best = choose_best(p for s, p in levels if s == contra)
            assert best == fill["price4"]
            assert sum(order[2] for order in levels[contra, best].values()) >= fill["shares"]
            taker_checked += 1

assert not by_record and not orders
assert maker_checked > 0 and taker_checked > 0
for path, fills in fills_by_case.items():
    print(Path(path).stem, "audited_fills=", len(fills))
print(f"audited {maker_checked} maker and {taker_checked} taker fills against the source records")
