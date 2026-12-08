#!/usr/bin/env python3
"""Job-local discovery caching for tap-tester; never used by the installed tap."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


def _validate_catalog(handle):
    handle.seek(0)
    catalog = json.load(handle)
    if not isinstance(catalog, dict) or not isinstance(catalog.get("streams"), list):
        raise TypeError("Discovery output must be a catalog containing a streams list.")
    handle.seek(0)


def _run(arguments):
    real_tap = Path(os.environ["TAP_QUALTRICS_REAL_TAP_PATH"]).resolve(strict=True)
    if real_tap == Path(__file__).resolve():
        raise ValueError("The real tap path points to the discovery wrapper itself.")
    command = [str(real_tap), *arguments]
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    parser.add_argument("-c", "--config")
    parser.add_argument("-d", "--discover", action="store_true")
    options, remaining = parser.parse_known_args(arguments)

    if not options.discover or not options.config or remaining:
        return subprocess.run(command, check=False).returncode

    with Path(options.config).open(encoding="utf-8") as handle:
        config = json.load(handle)
    stat = real_tap.stat()
    fingerprint = json.dumps(
        {
            "config": config,
            "tap": str(real_tap),
            "mtime_ns": stat.st_mtime_ns,
            "size": stat.st_size,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    cache_dir = Path(os.environ["TAP_QUALTRICS_DISCOVERY_CACHE_DIR"])
    cache_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    cache_path = cache_dir / f"{hashlib.sha256(fingerprint).hexdigest()}.json"

    if cache_path.exists():
        print("DISCOVERY_CACHE hit: reusing successful discovery for identical config.", file=sys.stderr)
        with cache_path.open("rb") as handle:
            _validate_catalog(handle)
            shutil.copyfileobj(handle, sys.stdout.buffer)
        return 0

    print("DISCOVERY_CACHE miss: running real tap discovery.", file=sys.stderr)
    descriptor, temporary_name = tempfile.mkstemp(prefix="discovery-", dir=cache_dir)
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w+b") as output:
            # Keep stderr inherited so API progress and failures remain visible to CI.
            result = subprocess.run(command, stdout=output, check=False)
            if result.returncode == 0:
                _validate_catalog(output)
            else:
                output.seek(0)
            shutil.copyfileobj(output, sys.stdout.buffer)
        if result.returncode == 0:
            temporary_path.replace(cache_path)
        return result.returncode
    finally:
        temporary_path.unlink(missing_ok=True)


def main(arguments=None):
    try:
        code = _run(sys.argv[1:] if arguments is None else arguments)
    except (OSError, ValueError, TypeError, KeyError) as error:
        print(f"CRITICAL Discovery cache wrapper: {error}", file=sys.stderr)
        return 1
    return code if code >= 0 else 128 - code


if __name__ == "__main__":
    sys.exit(main())
