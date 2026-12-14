"""CLI for dist-bulkhead-pool."""

from __future__ import annotations

import argparse
import json

from . import __version__
from .core import BulkheadFull, BulkheadPool


def build_parser():
    p = argparse.ArgumentParser(
        prog="dist-bulkhead-pool", description="Demo bulkhead saturation and stats."
    )
    p.add_argument("--downstream", default="payments")
    p.add_argument("--max-concurrent", type=int, default=2)
    p.add_argument("--attempts", type=int, default=5)
    p.add_argument("--json", action="store_true")
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    pool = BulkheadPool(max_concurrent=args.max_concurrent)
    held = []
    outcomes = []
    for i in range(args.attempts):
        try:
            pool.try_acquire(args.downstream)
            held.append(i)
            outcomes.append("acquired")
        except BulkheadFull:
            outcomes.append("rejected")
    report = {"outcomes": outcomes, "stats": pool.stats()}
    print(
        json.dumps(report, indent=2)
        if args.json
        else f"outcomes={outcomes} stats={report['stats']}"
    )
    for _ in held:
        pool.release(args.downstream)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
