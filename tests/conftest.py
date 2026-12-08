from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest

# Small but complete: 25 business days is enough for a full 20-day volatility window.
SMALL = dict(start=dt.date(2026, 7, 1), days=25, trades_per_day=60, quotes_per_day=120,
             duplicate_rate=0.01, crossed_rate=0.01, seed=7)


@pytest.fixture
def small_raw(tmp_path: Path):
    # Imported lazily so the DAG tests can run in the Airflow venv without numpy/pyarrow.
    from tradelake.generate import GenerateConfig, generate

    out = tmp_path / "raw"
    return out, generate(GenerateConfig(out_dir=out, **SMALL))
