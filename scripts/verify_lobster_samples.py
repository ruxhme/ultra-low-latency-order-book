"""Validate the public AAPL, MSFT, and SPY June 21, 2012 LOBSTER samples."""

import argparse
import hashlib
from pathlib import Path
import shutil
import subprocess
import tempfile
import urllib.request
import zipfile

DATE = "2012-06-21"
WINDOW = "34200000_37800000"
BASE_URL = "https://php.lobsterdata.com/info/sample/"
CHECKSUMS = {
    "AAPL": {
        30: "1a67be5d318c29a7462cf4a86f46d018c4235994cb2129bd553141e47ff0906b",
        50: "dac5ef12f918f34ba3ac64e013ccd1c64009dc7b17d3f247a3c81c71534ab0e5",
    },
    "MSFT": {
        30: "f1006d6b32d1023e367674ec490be4a844dc9ea1d2b0ce9a2d4b72481d0bc251",
        50: "5994afa0ff5edf4a7213f36bade73d2a5f3c2060d60c25260807c3245b307a17",
    },
    "SPY": {
        30: "b71c9717cc94f41cb6e0259fa784aae5b6d1ca20d81101f615f0965168bec8be",
        50: "2d562be866e6285aa6ca1e37a9a2ec4a6503b156a230948879beaf2431c7b991",
    },
}


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verified_archive(cache, symbol, depth):
    archive = cache / f"LOBSTER_SampleFile_{symbol}_{DATE}_{depth}.zip"
    expected = CHECKSUMS[symbol][depth]
    if archive.exists():
        if digest(archive) != expected:
            raise ValueError(f"{archive} does not match the pinned SHA-256")
        return archive
    with tempfile.TemporaryDirectory(dir=cache) as folder:
        download = Path(folder) / archive.name
        with urllib.request.urlopen(BASE_URL + archive.name, timeout=60) as response:
            with download.open("wb") as destination:
                shutil.copyfileobj(response, destination)
        if digest(download) != expected:
            raise ValueError(f"download of {archive.name} does not match the pinned SHA-256")
        download.rename(archive)
    return archive


def verify(verifier, cache, symbol):
    with tempfile.TemporaryDirectory(dir=cache, prefix=f"{symbol}-") as temporary:
        files = []
        for depth in (50, 30):
            archive_path = verified_archive(cache, symbol, depth)
            with zipfile.ZipFile(archive_path) as archive:
                for kind in ("message", "orderbook"):
                    member = f"{symbol}_{DATE}_{WINDOW}_{kind}_{depth}.csv"
                    local = Path(temporary) / member
                    with archive.open(member) as content, local.open("wb") as output:
                        shutil.copyfileobj(content, output)
                    files.append(str(local))
        result = subprocess.run([str(verifier), *files], check=True, capture_output=True, text=True)
        print(f"symbol={symbol} date={DATE} {result.stdout.strip()}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verifier", type=Path, default=Path("build/verify_lobster_depth"))
    parser.add_argument("--cache", type=Path, default=Path("build/lobster"))
    args = parser.parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)
    try:
        for symbol in CHECKSUMS:
            verify(args.verifier.resolve(), args.cache, symbol)
    except subprocess.CalledProcessError as exc:
        parser.exit(1, f"{symbol}: {exc.stderr}")
    except (OSError, ValueError, KeyError, zipfile.BadZipFile) as exc:
        parser.exit(1, f"LOBSTER sample validation: {exc}\n")


if __name__ == "__main__":
    main()
