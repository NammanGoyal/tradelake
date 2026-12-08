"""Command line entry point: ``python -m tradelake <command>``.

Each pipeline step is a separate command so Airflow (or make) can run, retry and
time them independently.
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
import time
from pathlib import Path

from tradelake.generate import GenerateConfig, generate
from tradelake.ingest import ingest
from tradelake.quality import DataQualityError, run_quality_gate
from tradelake.report import build_report


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="tradelake")
    sub = p.add_subparsers(dest="command", required=True)

    g = sub.add_parser("generate", help="write the seeded synthetic dataset")
    g.add_argument("--out", type=Path, default=Path("data/raw"))
    g.add_argument("--start", type=dt.date.fromisoformat, default=dt.date(2026, 7, 1))
    g.add_argument("--days", type=int, default=63)
    g.add_argument("--trades-per-day", type=int, default=400)
    g.add_argument("--quotes-per-day", type=int, default=800)
    g.add_argument("--seed", type=int, default=42)

    i = sub.add_parser("ingest", help="load raw files into DuckDB")
    i.add_argument("--raw", type=Path, default=Path("data/raw"))
    i.add_argument("--db", type=Path, default=Path("warehouse/tradelake.duckdb"))
    i.add_argument("--force", action="store_true", help="reload files even if unchanged")

    q = sub.add_parser("dq", help="run the raw data quality gate")
    q.add_argument("--db", type=Path, default=Path("warehouse/tradelake.duckdb"))

    r = sub.add_parser("report", help="write the static HTML report")
    r.add_argument("--db", type=Path, default=Path("warehouse/tradelake.duckdb"))
    r.add_argument("--out", type=Path, default=Path("reports/index.html"))

    args = p.parse_args(argv)
    t0 = time.perf_counter()

    if args.command == "generate":
        s = generate(GenerateConfig(
            out_dir=args.out, start=args.start, days=args.days,
            trades_per_day=args.trades_per_day, quotes_per_day=args.quotes_per_day,
            seed=args.seed,
        ))
        print(f"generated {s.days} days: {s.trade_rows:,} trade rows "
              f"({s.duplicate_trades} replayed duplicates), {s.quote_rows:,} quote rows "
              f"({s.crossed_quotes} crossed) -> {args.out}")
    elif args.command == "ingest":
        results = ingest(args.raw, args.db, force=args.force)
        loaded = [r for r in results if not r.skipped]
        print(f"ingest: {len(loaded)} file(s) loaded "
              f"({sum(r.rows for r in loaded):,} rows), "
              f"{len(results) - len(loaded)} unchanged file(s) skipped -> {args.db}")
    elif args.command == "dq":
        try:
            results = run_quality_gate(args.db)
        except DataQualityError as e:
            print(f"dq: {e}", file=sys.stderr)
            return 1
        for r in results:
            status = "pass" if r.passed else r.severity.upper()
            print(f"  {status:5} {r.name:30} failing_rows={r.failing_rows}")
        print("dq: no blocking failures")
    elif args.command == "report":
        print(f"report written to {build_report(args.db, args.out)}")

    print(f"[{args.command}] {time.perf_counter() - t0:.2f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
