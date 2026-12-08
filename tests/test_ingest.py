import datetime as dt

import duckdb
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest

from tradelake.ingest import discover_files, ingest, parse_partition_date


def _count(db, table):
    with duckdb.connect(str(db)) as con:
        return con.execute(f"SELECT count(*) FROM raw.{table}").fetchone()[0]


def test_parse_partition_date():
    assert parse_partition_date("date=2026-07-01") == dt.date(2026, 7, 1)
    for bad in ("2026-07-01", "date=2026-7-1", "dt=2026-07-01"):
        with pytest.raises(ValueError):
            parse_partition_date(bad)


def test_discover_files_layout_rules(tmp_path):
    (tmp_path / "trades/date=2026-07-01").mkdir(parents=True)
    (tmp_path / "trades/date=2026-07-01/trades.csv").write_text("x")
    (tmp_path / "trades/date=2026-07-01/notes.txt").write_text("ignored")
    (tmp_path / ".DS_Store").write_text("ignored")
    files = discover_files(tmp_path)
    assert [(f.dataset, f.partition_date, f.rel_path) for f in files] == [
        ("trades", dt.date(2026, 7, 1), "trades/date=2026-07-01/trades.csv")
    ]

    (tmp_path / "orders/date=2026-07-01").mkdir(parents=True)
    (tmp_path / "orders/date=2026-07-01/orders.csv").write_text("x")
    with pytest.raises(ValueError, match="unknown dataset"):
        discover_files(tmp_path)


def test_discover_rejects_files_outside_partitions(tmp_path):
    (tmp_path / "trades").mkdir()
    (tmp_path / "trades/loose.csv").write_text("x")
    with pytest.raises(ValueError, match="expected"):
        discover_files(tmp_path)


def test_ingest_loads_everything_then_is_idempotent(small_raw, tmp_path):
    raw, summary = small_raw
    db = tmp_path / "wh.duckdb"

    first = ingest(raw, db)
    assert not any(r.skipped for r in first)
    assert _count(db, "trades") == summary.trade_rows
    assert _count(db, "quotes") == summary.quote_rows

    second = ingest(raw, db)
    assert all(r.skipped for r in second)
    assert _count(db, "trades") == summary.trade_rows  # no double counting


def test_changed_file_replaces_its_rows(small_raw, tmp_path):
    raw, summary = small_raw
    db = tmp_path / "wh.duckdb"
    ingest(raw, db)

    path = raw / "trades/date=2026-07-01/trades.csv"
    table = pacsv.read_csv(path)
    pacsv.write_csv(table.slice(0, 10), path)  # upstream re-delivers a corrected file

    results = ingest(raw, db)
    reloaded = [r for r in results if not r.skipped]
    assert [(r.rel_path, r.rows) for r in reloaded] == [
        ("trades/date=2026-07-01/trades.csv", 10)
    ]
    assert _count(db, "trades") == summary.trade_rows - table.num_rows + 10


def test_bad_file_is_rolled_back(small_raw, tmp_path):
    raw, summary = small_raw
    db = tmp_path / "wh.duckdb"
    ingest(raw, db)

    bad_dir = raw / "trades/date=2026-09-01"
    bad_dir.mkdir()
    (bad_dir / "trades.csv").write_text("trade_id,ts,symbol,price\nX-1,2026-09-01 14:00:00,AAPL,1.0\n")
    with pytest.raises(duckdb.Error):
        ingest(raw, db)

    assert _count(db, "trades") == summary.trade_rows
    with duckdb.connect(str(db)) as con:
        logged = con.execute(
            "SELECT count(*) FROM raw._ingest_log WHERE source_file LIKE '%2026-09-01%'"
        ).fetchone()[0]
    assert logged == 0


def test_parquet_trades_are_supported(small_raw, tmp_path):
    raw, _ = small_raw
    src = raw / "trades/date=2026-07-01/trades.csv"
    table = pacsv.read_csv(src)
    src.unlink()
    pq.write_table(table, raw / "trades/date=2026-07-01/trades.parquet")

    db = tmp_path / "wh.duckdb"
    results = {r.rel_path: r.rows for r in ingest(raw, db)}
    assert results["trades/date=2026-07-01/trades.parquet"] == table.num_rows


def test_empty_raw_dir_is_an_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        ingest(tmp_path, tmp_path / "wh.duckdb")
