"""Download and validate the seven public Nasdaq samples used by the audit."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date
import hashlib
from pathlib import Path
import re
import subprocess
import tempfile


SAMPLES = {
    date(2019, 1, 30): 4_764_426_091,
    date(2019, 3, 27): 5_510_131_732,
    date(2019, 7, 30): 3_662_140_094,
    date(2019, 8, 30): 4_075_649_457,
    date(2019, 10, 30): 3_872_931_242,
    date(2019, 12, 30): 3_524_013_057,
    date(2020, 1, 30): 5_597_158_940,
}
KNOWN_SHA256 = {
    date(2019, 1, 30): "8c97b5b13bc451c012c2466fb7e258da134dab29aa47b67fe7b0088c78e870be",
    date(2019, 3, 27): "7997025b9e09dd6c2ecb0bfa48a856197e6e800711ab67367ee0f2ab724b9ba8",
    date(2019, 7, 30): "c65784c48c28735901ae442dc00e215834218a359bc12a139ab4eec209bc2d4a",
    date(2019, 8, 30): "2f6639a37487f377851883ed54171f5565f164556c1855a28abc8475ce408b47",
    date(2019, 10, 30): "0ad86b61a0eb7f1bce2cffca0e08c8658026451c68657ea6b06f61ff3710b999",
    date(2019, 12, 30): "ef03df46a27e6bda4dead017f84c2e3979df7211f02c7868b51d53fceb99c689",
    date(2020, 1, 30): "8f5399155242f8d84338c36fdd78a47c0b0aa3df5707829b20c5158c258364c6",
}
BASE = "https://emi.nasdaq.com/ITCH/Nasdaq%20ITCH/"


def fetch_part(day, part, size, parts, directory):
    first = part * size // parts
    last = (part + 1) * size // parts - 1
    path = directory / f"part-{part}"
    headers = path.with_suffix(".headers")
    url = BASE + day.strftime("%m%d%Y") + f".NASDAQ_ITCH50.gz?archive-part={part}"
    code = subprocess.check_output([
        "curl", "--fail", "--location", "--silent", "--show-error", "--retry", "2",
        "--retry-delay", "2", "--connect-timeout", "20", "--max-time", "600", "--range",
        f"{first}-{last}", "--dump-header", str(headers), "--output", str(path),
        "--write-out", "%{http_code}", url,
    ], text=True)
    expected = f"bytes {first}-{last}/{size}"
    ranges = re.findall(r"^content-range:\s*(.*?)\s*$", headers.read_text(), re.I | re.M)
    if code != "206" or not ranges or ranges[-1] != expected or path.stat().st_size != last - first + 1:
        raise ValueError(f"{day} received an invalid byte range for part {part}")
    print(f"{day} downloaded part {part + 1}/{parts}", flush=True)
    return path


def extract(day, engine, symbol, root, chunks):
    with tempfile.TemporaryDirectory(prefix=f".{day}-", dir=root) as work:
        folder = Path(work)
        with ThreadPoolExecutor(max_workers=chunks) as pool:
            parts = list(pool.map(lambda part: fetch_part(day, part, SAMPLES[day], chunks, folder),
                                  range(chunks)))
        digest = hashlib.sha256()
        for part in parts:
            with part.open("rb") as stream:
                while block := stream.read(4 * 1024 * 1024):
                    digest.update(block)
        sha256 = digest.hexdigest()
        if day in KNOWN_SHA256 and sha256 != KNOWN_SHA256[day]:
            raise ValueError(f"{day} archive SHA-256 mismatch")
        print(f"{day} archive_bytes={SAMPLES[day]} sha256={sha256}", flush=True)

        binary = folder / "symbol.itch"
        with subprocess.Popen(["cat", *map(str, parts)], stdout=subprocess.PIPE) as archive:
            with subprocess.Popen(["gzip", "-dc"], stdin=archive.stdout, stdout=subprocess.PIPE) as gzip:
                archive.stdout.close()
                with binary.open("wb") as output:
                    replay = subprocess.run([str(engine), "extract-itch-symbol", "-", "--symbol", symbol],
                                            stdin=gzip.stdout, stdout=output, stderr=subprocess.PIPE, text=True)
                gzip.stdout.close()
                if gzip.wait() or replay.returncode:
                    raise ValueError(f"{day} failed gzip or ITCH validation: {replay.stderr.strip()}")
            if archive.wait():
                raise ValueError(f"{day} failed to read downloaded ranges")
        print(f"{day} {replay.stderr.strip()}", flush=True)
        bbo = folder / "symbol.csv"
        with bbo.open("w") as output:
            subprocess.run([str(engine), "export-itch-bbo", str(binary), "--symbol", symbol],
                           stdout=output, check=True)
        binary.rename(root / f"{day}.itch")
        bbo.rename(root / f"{day}.csv")
        (root / f"{day}.sha256").write_text(sha256 + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--symbol", default="AAPL")
    parser.add_argument("--parallel", type=int, default=2)
    parser.add_argument("--chunks", type=int, default=4)
    parser.add_argument("--date", type=date.fromisoformat, action="append", choices=tuple(SAMPLES))
    args = parser.parse_args()
    if args.parallel not in range(1, 4) or args.chunks not in range(1, 9):
        parser.error("use 1–3 concurrent sessions and 1–8 ranges per session")
    days = sorted(set(args.date or SAMPLES))
    args.output.mkdir(parents=True, exist_ok=True)
    try:
        with ThreadPoolExecutor(max_workers=args.parallel) as pool:
            list(pool.map(lambda day: extract(day, args.engine.resolve(), args.symbol,
                                              args.output, args.chunks), days))
    except (ValueError, OSError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"Nasdaq session preparation: {exc}\n")


if __name__ == "__main__":
    main()
