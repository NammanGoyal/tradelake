"""Static HTML report built from the marts. No web server, no JS, no extra deps:
one self-contained file with a summary table, a price sparkline per symbol, and the
latest data quality run."""

from __future__ import annotations

import datetime as dt
import html
from pathlib import Path

import duckdb

SUMMARY_SQL = """
WITH bounds AS (
    SELECT symbol, min(trade_date) AS first_day, max(trade_date) AS last_day
    FROM marts.fct_daily_ohlcv GROUP BY symbol
)
SELECT
    s.symbol,
    s.sector,
    b.first_day,
    b.last_day,
    first_bar.close                         AS first_close,
    last_bar.close                          AS last_close,
    last_bar.close / first_bar.close - 1    AS period_return,
    vol.vol_annualized                      AS latest_vol_annualized,
    q.avg_spread_bps,
    totals.volume                           AS total_volume
FROM marts.dim_symbols s
JOIN bounds b USING (symbol)
JOIN marts.fct_daily_ohlcv first_bar
  ON first_bar.symbol = s.symbol AND first_bar.trade_date = b.first_day
JOIN marts.fct_daily_ohlcv last_bar
  ON last_bar.symbol = s.symbol AND last_bar.trade_date = b.last_day
LEFT JOIN marts.fct_rolling_volatility vol
  ON vol.symbol = s.symbol AND vol.trade_date = b.last_day
LEFT JOIN (SELECT symbol, avg(avg_spread_bps) AS avg_spread_bps
           FROM marts.fct_daily_quote_stats GROUP BY symbol) q USING (symbol)
JOIN (SELECT symbol, sum(volume) AS volume FROM marts.fct_daily_ohlcv GROUP BY symbol) totals
  USING (symbol)
ORDER BY s.symbol
"""

ROW_COUNT_TABLES = [
    "raw.trades", "raw.quotes", "staging.stg_trades", "staging.stg_quotes",
    "marts.fct_daily_ohlcv", "marts.fct_daily_returns", "marts.fct_rolling_volatility",
    "marts.fct_daily_quote_stats",
]


def sparkline(values: list[float], width: int = 220, height: int = 48) -> str:
    """Inline SVG polyline scaled to the min/max of ``values``."""
    if len(values) < 2:
        return ""
    lo, hi = min(values), max(values)
    span = (hi - lo) or 1.0
    step = width / (len(values) - 1)
    points = " ".join(
        f"{i * step:.1f},{height - (v - lo) / span * height:.1f}" for i, v in enumerate(values)
    )
    colour = "#15803d" if values[-1] >= values[0] else "#b91c1c"
    return (
        f'<svg width="{width}" height="{height}" viewBox="0 -2 {width} {height + 4}">'
        f'<polyline fill="none" stroke="{colour}" stroke-width="1.5" points="{points}"/></svg>'
    )


def _pct(x: float | None) -> str:
    return "n/a" if x is None else f"{x * 100:.2f}%"


def build_report(db_path: Path, out_path: Path) -> Path:
    with duckdb.connect(str(db_path), read_only=True) as con:
        summary = con.execute(SUMMARY_SQL).fetchall()
        closes: dict[str, list[float]] = {}
        for symbol, close in con.execute(
            "SELECT symbol, close FROM marts.fct_daily_ohlcv ORDER BY symbol, trade_date"
        ).fetchall():
            closes.setdefault(symbol, []).append(close)
        counts = [(t, con.execute(f"SELECT count(*) FROM {t}").fetchone()[0])
                  for t in ROW_COUNT_TABLES]
        dq = con.execute(
            """
            SELECT check_name, severity, failing_rows, passed, description
            FROM raw._dq_results
            WHERE run_id = (SELECT run_id FROM raw._dq_results ORDER BY run_at DESC LIMIT 1)
            ORDER BY severity, check_name
            """
        ).fetchall()

    rows_html = "\n".join(
        "<tr>"
        f"<td><b>{html.escape(sym)}</b><br><small>{html.escape(sector)}</small></td>"
        f"<td>{first_day} &rarr; {last_day}</td>"
        f"<td>{first_close:,.2f} &rarr; {last_close:,.2f}</td>"
        f"<td>{_pct(ret)}</td><td>{_pct(vol)}</td>"
        f"<td>{'n/a' if spread is None else f'{spread:.2f}'}</td>"
        f"<td>{total_volume:,}</td>"
        f"<td>{sparkline(closes.get(sym, []))}</td>"
        "</tr>"
        for (sym, sector, first_day, last_day, first_close, last_close, ret, vol, spread,
             total_volume) in summary
    )
    counts_html = "\n".join(f"<tr><td><code>{t}</code></td><td>{n:,}</td></tr>" for t, n in counts)
    dq_html = "\n".join(
        f"<tr><td><code>{html.escape(name)}</code></td><td>{sev}</td><td>{rows:,}</td>"
        f"<td>{'pass' if ok else ('FAIL' if sev == 'error' else 'warn')}</td>"
        f"<td>{html.escape(desc)}</td></tr>"
        for name, sev, rows, ok, desc in dq
    )
    generated = dt.datetime.now(dt.UTC).strftime("%Y-%m-%d %H:%M UTC")
    page = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>tradelake report</title>
<style>
body {{ font: 14px/1.4 system-ui, sans-serif; margin: 2rem auto; max-width: 1100px; color: #111; }}
table {{ border-collapse: collapse; margin-bottom: 2rem; width: 100%; }}
th, td {{ border-bottom: 1px solid #ddd; padding: .4rem .6rem; text-align: left; vertical-align: middle; }}
th {{ background: #f4f4f5; }} small {{ color: #666; }}
</style></head><body>
<h1>tradelake daily market report</h1>
<p>Synthetic, seeded trades and quotes (not real market prices). Generated {generated}.</p>
<h2>Symbols</h2>
<table><tr><th>Symbol</th><th>Period</th><th>Close</th><th>Period return</th>
<th>20d vol (ann.)</th><th>Avg spread (bps)</th><th>Volume</th><th>Close</th></tr>
{rows_html}
</table>
<h2>Row counts</h2>
<table><tr><th>Table</th><th>Rows</th></tr>
{counts_html}
</table>
<h2>Latest data quality run</h2>
<table><tr><th>Check</th><th>Severity</th><th>Failing rows</th><th>Status</th><th>Rule</th></tr>
{dq_html}
</table>
</body></html>
"""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(page, encoding="utf-8")
    return out_path
