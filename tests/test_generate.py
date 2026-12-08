import datetime as dt
import filecmp

import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import pytest

from tradelake.generate import SYMBOLS, GenerateConfig, business_days, generate


def test_business_days_skips_weekends():
    # 2026-07-03 is a Friday, so the next business day is Monday 07-06.
    days = business_days(dt.date(2026, 7, 2), 3)
    assert days == [dt.date(2026, 7, 2), dt.date(2026, 7, 3), dt.date(2026, 7, 6)]
    assert business_days(dt.date(2026, 7, 4), 0) == []
    with pytest.raises(ValueError):
        business_days(dt.date(2026, 7, 1), -1)


def test_same_seed_gives_identical_files(tmp_path):
    a, b, c = tmp_path / "a", tmp_path / "b", tmp_path / "c"
    generate(GenerateConfig(out_dir=a, days=2, seed=1))
    generate(GenerateConfig(out_dir=b, days=2, seed=1))
    generate(GenerateConfig(out_dir=c, days=2, seed=2))
    rel = "trades/date=2026-07-01/trades.csv"
    assert filecmp.cmp(a / rel, b / rel, shallow=False)
    assert not filecmp.cmp(a / rel, c / rel, shallow=False)


def test_layout_and_row_counts_match_summary(small_raw):
    raw, summary = small_raw
    trade_files = sorted(raw.glob("trades/date=*/trades.csv"))
    quote_files = sorted(raw.glob("quotes/date=*/quotes.parquet"))
    assert len(trade_files) == len(quote_files) == summary.days == 25
    assert sum(pacsv.read_csv(f).num_rows for f in trade_files) == summary.trade_rows
    assert sum(pq.read_table(f).num_rows for f in quote_files) == summary.quote_rows
    # Dirty rows are injected on purpose; with 1% rates there must be some.
    assert summary.duplicate_trades > 0 and summary.crossed_quotes > 0


def test_rows_are_inside_the_session_and_valid(small_raw):
    raw, _ = small_raw
    t = pacsv.read_csv(raw / "trades/date=2026-07-01/trades.csv").to_pydict()
    assert set(t["symbol"]) == set(SYMBOLS)
    assert set(t["side"]) == {"B", "S"}
    assert min(t["price"]) > 0 and min(t["size"]) > 0
    for ts in t["ts"]:
        assert ts.date() == dt.date(2026, 7, 1)
        assert dt.time(13, 30) <= ts.time() < dt.time(20, 0)
    q = pq.read_table(raw / "quotes/date=2026-07-01/quotes.parquet").to_pydict()
    valid = sum(b <= a for b, a in zip(q["bid"], q["ask"]))
    assert valid >= 0.95 * len(q["bid"])  # all except the injected crossed quotes
