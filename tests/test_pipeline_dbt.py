"""End-to-end: generate -> ingest -> quality gate -> dbt build -> report, on a small
dataset in a temp directory. The marts are then checked against values recomputed
independently in Python from the raw files, so the SQL is tested against a second
implementation rather than against itself."""

from __future__ import annotations

import json
import math
import os
import shutil
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

import duckdb
import numpy as np
import pyarrow.csv as pacsv
import pytest

from tradelake.generate import GenerateConfig, generate
from tradelake.ingest import ingest
from tradelake.quality import run_quality_gate
from tradelake.report import build_report
from tests.conftest import SMALL

DBT_DIR = Path(__file__).resolve().parents[1] / "transform"


def dbt_build(db: Path, work: Path) -> tuple[int, dict[str, str]]:
    """Run `dbt build` against ``db`` in a subprocess, exactly as the DAG and Makefile
    do. (In-process dbtRunner keeps its DuckDB handle open, which blocks later reads.)
    Returns the exit code and {node id: status} from run_results.json."""
    dbt = Path(sys.executable).with_name("dbt")
    proc = subprocess.run(
        [str(dbt), "build", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR),
         "--target-path", str(work / "target"), "--log-path", str(work / "logs")],
        env={**os.environ, "TRADELAKE_DB_PATH": str(db)},
        capture_output=True, text=True, check=False,
    )
    results = json.loads((work / "target/run_results.json").read_text())["results"]
    # unique_id looks like "test.tradelake.<test name>.<hash>"; key by what follows the project
    statuses = {r["unique_id"].split(".", 2)[2]: r["status"] for r in results}
    if proc.returncode not in (0, 1):
        raise RuntimeError(proc.stdout + proc.stderr)
    return proc.returncode, statuses


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    root = tmp_path_factory.mktemp("pipeline")
    raw, db = root / "raw", root / "wh.duckdb"
    summary = generate(GenerateConfig(out_dir=raw, **SMALL))
    ingest(raw, db)
    run_quality_gate(db)
    code, statuses = dbt_build(db, root)
    assert code == 0, {k: v for k, v in statuses.items() if v not in ("pass", "success")}
    return root, raw, db, summary


def python_daily_bars(raw: Path) -> dict[tuple[str, str], dict]:
    """Reference OHLCV/VWAP computed straight from the CSV files."""
    seen, by_key = set(), defaultdict(list)
    for f in sorted(raw.glob("trades/date=*/trades.csv")):
        t = pacsv.read_csv(f).to_pylist()
        for row in t:
            if row["trade_id"] in seen:
                continue  # replayed duplicate
            seen.add(row["trade_id"])
            by_key[(row["symbol"], row["ts"].date().isoformat())].append(row)
    bars = {}
    for key, rows in by_key.items():
        rows.sort(key=lambda r: (r["ts"], r["trade_id"]))
        volume = sum(r["size"] for r in rows)
        bars[key] = {
            "open": rows[0]["price"], "high": max(r["price"] for r in rows),
            "low": min(r["price"] for r in rows), "close": rows[-1]["price"],
            "volume": volume, "trade_count": len(rows),
            "vwap": sum(r["price"] * r["size"] for r in rows) / volume,
        }
    return bars


def test_staging_removes_duplicates_and_crossed_quotes(built):
    _, _, db, summary = built
    with duckdb.connect(str(db), read_only=True) as con:
        stg_trades = con.execute("SELECT count(*) FROM staging.stg_trades").fetchone()[0]
        stg_quotes = con.execute("SELECT count(*) FROM staging.stg_quotes").fetchone()[0]
    assert stg_trades == summary.trade_rows - summary.duplicate_trades
    assert stg_quotes == summary.quote_rows - summary.crossed_quotes


def test_ohlcv_and_vwap_match_python_reference(built):
    _, raw, db, _ = built
    expected = python_daily_bars(raw)
    with duckdb.connect(str(db), read_only=True) as con:
        rows = con.execute(
            "SELECT symbol, strftime(trade_date, '%Y-%m-%d'), open, high, low, close, "
            "volume, trade_count, vwap FROM marts.fct_daily_ohlcv"
        ).fetchall()
    assert len(rows) == len(expected) == 8 * 25
    for sym, day, o, h, lo, c, vol, n, vwap in rows:
        e = expected[(sym, day)]
        assert (o, h, lo, c, vol, n) == (
            e["open"], e["high"], e["low"], e["close"], e["volume"], e["trade_count"]
        ), (sym, day)
        assert vwap == pytest.approx(e["vwap"], rel=1e-12)


def test_returns_and_volatility_match_numpy(built):
    _, _, db, _ = built
    with duckdb.connect(str(db), read_only=True) as con:
        closes = con.execute(
            "SELECT close FROM marts.fct_daily_ohlcv WHERE symbol = 'NVDA' ORDER BY trade_date"
        ).fetchall()
        returns = con.execute(
            "SELECT simple_return, log_return FROM marts.fct_daily_returns "
            "WHERE symbol = 'NVDA' ORDER BY trade_date"
        ).fetchall()
        vols = con.execute(
            "SELECT window_obs, vol_annualized FROM marts.fct_rolling_volatility "
            "WHERE symbol = 'NVDA' ORDER BY trade_date"
        ).fetchall()

    c = np.array([x[0] for x in closes])
    log_r = np.log(c[1:] / c[:-1])
    assert returns[0] == (None, None)  # no previous close on day one
    assert [r[1] for r in returns[1:]] == pytest.approx(list(log_r), rel=1e-12)
    assert [r[0] for r in returns[1:]] == pytest.approx(list(c[1:] / c[:-1] - 1), rel=1e-12)

    # 24 returns -> windows 1..19 are partial (NULL), windows 20..24 are full.
    assert [v[0] for v in vols] == list(range(1, 21)) + [20] * 4
    assert all(v[1] is None for v in vols[:19])
    for i, (_, vol) in enumerate(vols[19:], start=19):
        window = log_r[i - 19 : i + 1]
        assert vol == pytest.approx(np.std(window, ddof=1) * math.sqrt(252), rel=1e-9)


def test_report_lists_every_symbol(built):
    root, _, db, _ = built
    html = build_report(db, root / "report.html").read_text()
    for sym in ("AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "JPM", "XOM", "JNJ"):
        assert f"<b>{sym}</b>" in html
    assert "<svg" in html and "trades_duplicate_ids" in html


def test_dbt_tests_catch_an_unknown_symbol(built, tmp_path):
    """The relationships test must fail when a trade references a symbol that is not in
    the reference data. Proves the dbt tests are wired up, not just green."""
    _, _, db, _ = built
    bad_db = tmp_path / "bad.duckdb"
    shutil.copy(db, bad_db)
    with duckdb.connect(str(bad_db)) as con:
        con.execute(
            "INSERT INTO raw.trades VALUES ('ZZZZ-1', '2026-07-01 14:00:00', 'ZZZZ', 10.0, "
            "100, 'B', 'trades/date=2026-07-01/trades.csv', now()::TIMESTAMP)"
        )
    code, statuses = dbt_build(bad_db, tmp_path)
    assert code == 1
    failed = {name for name, status in statuses.items() if status in ("fail", "error")}
    assert any(name.startswith("relationships_stg_trades_symbol") for name in failed), failed
