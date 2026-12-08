"""Seeded synthetic trades and quotes.

Free tick-level market data downloads are rate limited, change format, or need an
account, so the pipeline runs on a generated dataset instead. The same seed always
produces byte-identical files, which keeps tests and README numbers reproducible.

Layout written under ``out_dir`` (one partition per trading day, Hive style):

    trades/date=2026-07-01/trades.csv      CSV, all symbols for that day
    quotes/date=2026-07-01/quotes.parquet  Parquet, all symbols for that day

Prices follow a geometric random walk per symbol. A small, known fraction of rows is
deliberately dirty (replayed duplicate trades, crossed quotes) so the quality checks
and the dbt staging layer have something real to catch.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

# symbol -> (starting price, annualised volatility). Tickers are real, prices are not.
SYMBOLS: dict[str, tuple[float, float]] = {
    "AAPL": (190.0, 0.25),
    "MSFT": (420.0, 0.22),
    "NVDA": (120.0, 0.50),
    "AMZN": (180.0, 0.30),
    "GOOGL": (165.0, 0.28),
    "JPM": (200.0, 0.20),
    "XOM": (115.0, 0.24),
    "JNJ": (155.0, 0.15),
}

SESSION_OPEN_UTC = dt.time(13, 30)  # 09:30 New York (EDT)
SESSION_SECONDS = 6 * 3600 + 30 * 60  # 6.5 hour session
TRADING_DAYS_PER_YEAR = 252


@dataclass(frozen=True)
class GenerateConfig:
    out_dir: Path
    start: dt.date = dt.date(2026, 7, 1)
    days: int = 63  # roughly one quarter of business days
    trades_per_day: int = 400  # mean trades per symbol per day
    quotes_per_day: int = 800  # mean quotes per symbol per day
    duplicate_rate: float = 0.002  # fraction of trades replayed with the same trade_id
    crossed_rate: float = 0.001  # fraction of quotes with bid > ask
    seed: int = 42


@dataclass(frozen=True)
class GenerateSummary:
    days: int
    trade_rows: int
    quote_rows: int
    duplicate_trades: int
    crossed_quotes: int


def business_days(start: dt.date, n: int) -> list[dt.date]:
    """Return the first ``n`` Monday-Friday dates on or after ``start``.

    Exchange holidays are ignored on purpose; the data is synthetic.
    """
    if n < 0:
        raise ValueError("n must be non-negative")
    out: list[dt.date] = []
    d = start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d)
        d += dt.timedelta(days=1)
    return out


def _unique_sorted_offsets(rng: np.random.Generator, n: int) -> np.ndarray:
    """Sorted, strictly increasing microsecond offsets inside the session."""
    offsets = np.unique(rng.integers(0, SESSION_SECONDS * 1_000_000, size=n))
    return offsets.astype("int64")


def _day_symbol(
    rng: np.random.Generator,
    cfg: GenerateConfig,
    day: dt.date,
    symbol: str,
    open_price: float,
    annual_vol: float,
) -> tuple[dict[str, np.ndarray], dict[str, np.ndarray], float]:
    session_start = np.datetime64(dt.datetime.combine(day, SESSION_OPEN_UTC), "us")

    # Trades: a random walk whose total daily variance matches the annual vol.
    n_trades = max(2, int(rng.poisson(cfg.trades_per_day)))
    t_off = _unique_sorted_offsets(rng, n_trades)
    n_trades = len(t_off)
    step_sigma = annual_vol / np.sqrt(TRADING_DAYS_PER_YEAR) / np.sqrt(n_trades)
    log_path = np.log(open_price) + np.cumsum(rng.normal(0.0, step_sigma, n_trades))
    prices = np.round(np.exp(log_path), 2)
    sizes = (rng.geometric(0.3, n_trades) * 10).astype("int64")
    sides = np.where(rng.random(n_trades) < 0.5, "B", "S")
    seq = np.arange(1, n_trades + 1)
    trade_ids = np.char.add(f"{symbol}-{day:%Y%m%d}-", np.char.zfill(seq.astype(str), 6))
    trades = {
        "trade_id": trade_ids,
        "ts": session_start + t_off.astype("timedelta64[us]"),
        "symbol": np.full(n_trades, symbol),
        "price": prices,
        "size": sizes,
        "side": sides,
    }

    # Quotes: mid follows the trade path, spread is 1-5 bps, at least one tick wide.
    n_quotes = max(2, int(rng.poisson(cfg.quotes_per_day)))
    q_off = _unique_sorted_offsets(rng, n_quotes)
    n_quotes = len(q_off)
    mid = np.interp(q_off, t_off, prices)
    half_spread = mid * rng.uniform(1.0, 5.0, n_quotes) / 2 / 10_000
    bid = np.floor((mid - half_spread) * 100) / 100
    ask = np.maximum(np.ceil((mid + half_spread) * 100) / 100, bid + 0.01)
    quotes = {
        "ts": session_start + q_off.astype("timedelta64[us]"),
        "symbol": np.full(n_quotes, symbol),
        "bid": np.round(bid, 2),
        "ask": np.round(ask, 2),
        "bid_size": (rng.integers(1, 20, n_quotes) * 100).astype("int64"),
        "ask_size": (rng.integers(1, 20, n_quotes) * 100).astype("int64"),
    }
    return trades, quotes, float(prices[-1])


def _concat(parts: list[dict[str, np.ndarray]]) -> dict[str, np.ndarray]:
    return {k: np.concatenate([p[k] for p in parts]) for k in parts[0]}


def generate(cfg: GenerateConfig) -> GenerateSummary:
    """Write the dataset described by ``cfg`` and return row counts."""
    rng = np.random.default_rng(cfg.seed)
    last_close = {s: p for s, (p, _) in SYMBOLS.items()}
    trade_rows = quote_rows = dups = crossed = 0

    days = business_days(cfg.start, cfg.days)
    for day in days:
        t_parts, q_parts = [], []
        for symbol, (_, vol) in SYMBOLS.items():
            t, q, close = _day_symbol(rng, cfg, day, symbol, last_close[symbol], vol)
            last_close[symbol] = close
            t_parts.append(t)
            q_parts.append(q)
        trades, quotes = _concat(t_parts), _concat(q_parts)

        # Dirty data 1: an upstream retry replays some trades verbatim.
        n_dup = int(rng.binomial(len(trades["trade_id"]), cfg.duplicate_rate))
        if n_dup:
            idx = rng.choice(len(trades["trade_id"]), size=n_dup, replace=False)
            trades = {k: np.concatenate([v, v[idx]]) for k, v in trades.items()}
        # Dirty data 2: a feed glitch swaps bid and ask on a few quotes.
        n_cross = int(rng.binomial(len(quotes["bid"]), cfg.crossed_rate))
        if n_cross:
            idx = rng.choice(len(quotes["bid"]), size=n_cross, replace=False)
            quotes["bid"][idx], quotes["ask"][idx] = quotes["ask"][idx], quotes["bid"][idx].copy()

        trade_dir = cfg.out_dir / "trades" / f"date={day.isoformat()}"
        quote_dir = cfg.out_dir / "quotes" / f"date={day.isoformat()}"
        trade_dir.mkdir(parents=True, exist_ok=True)
        quote_dir.mkdir(parents=True, exist_ok=True)
        pacsv.write_csv(pa.table(trades), trade_dir / "trades.csv")
        pq.write_table(pa.table(quotes), quote_dir / "quotes.parquet")

        trade_rows += len(trades["trade_id"])
        quote_rows += len(quotes["bid"])
        dups += n_dup
        crossed += n_cross

    return GenerateSummary(len(days), trade_rows, quote_rows, dups, crossed)
