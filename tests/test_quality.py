import duckdb
import pytest

from tradelake.ingest import ingest
from tradelake.quality import DataQualityError, run_quality_gate


def test_clean_data_passes_and_warnings_match_injected_rows(small_raw, tmp_path):
    raw, summary = small_raw
    db = tmp_path / "wh.duckdb"
    ingest(raw, db)

    results = {r.name: r for r in run_quality_gate(db)}
    assert all(r.passed for r in results.values() if r.severity == "error")
    assert results["trades_duplicate_ids"].failing_rows == summary.duplicate_trades
    assert results["quotes_crossed"].failing_rows == summary.crossed_quotes
    assert results["trades_symbol_day_coverage"].passed


def test_bad_rows_fail_the_gate_and_are_recorded(small_raw, tmp_path):
    raw, _ = small_raw
    db = tmp_path / "wh.duckdb"
    ingest(raw, db)
    with duckdb.connect(str(db)) as con:
        con.execute(
            """
            INSERT INTO raw.trades VALUES
              ('BAD-1', '2026-07-01 14:00:00', 'AAPL', -5.0, 100, 'B',
               'trades/date=2026-07-01/trades.csv', now()::TIMESTAMP),
              ('BAD-2', '2026-07-09 14:00:00', 'AAPL', 10.0, 100, 'X',
               'trades/date=2026-07-01/trades.csv', now()::TIMESTAMP)
            """
        )

    with pytest.raises(DataQualityError) as exc:
        run_quality_gate(db)
    message = str(exc.value)
    for name in ("trades_positive_price_size", "trades_valid_side", "trades_in_partition"):
        assert f"{name}=1" in message

    with duckdb.connect(str(db)) as con:
        failed = con.execute(
            "SELECT check_name FROM raw._dq_results WHERE NOT passed AND severity = 'error' "
            "ORDER BY check_name"
        ).fetchall()
    assert [f[0] for f in failed] == [
        "trades_in_partition", "trades_positive_price_size", "trades_valid_side"
    ]
