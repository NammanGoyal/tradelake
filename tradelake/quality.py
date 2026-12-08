"""Data quality gate on the ``raw`` schema, run after ingestion and before dbt.

Each check is a SQL query that counts offending rows. ``error`` checks stop the
pipeline; ``warn`` checks are known, tolerated issues that the dbt staging layer
cleans up (duplicates are deduplicated, crossed quotes are filtered) and are recorded
so their size is visible over time.

dbt tests run later, on the modelled tables. The split is deliberate: this gate stops
bad files from reaching the models at all, dbt tests check the models' own logic.
"""

from __future__ import annotations

import datetime as dt
import uuid
from dataclasses import dataclass
from pathlib import Path

import duckdb


@dataclass(frozen=True)
class Check:
    name: str
    severity: str  # "error" | "warn"
    sql: str  # must return a single integer: the number of failing rows
    description: str


@dataclass(frozen=True)
class CheckResult:
    name: str
    severity: str
    failing_rows: int
    description: str

    @property
    def passed(self) -> bool:
        return self.failing_rows == 0


class DataQualityError(RuntimeError):
    pass


_PARTITION_DATE = "CAST(regexp_extract(_source_file, 'date=(\\d{4}-\\d{2}-\\d{2})', 1) AS DATE)"

CHECKS: list[Check] = [
    Check(
        "trades_not_empty", "error",
        "SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM raw.trades",
        "raw.trades has at least one row",
    ),
    Check(
        "quotes_not_empty", "error",
        "SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM raw.quotes",
        "raw.quotes has at least one row",
    ),
    Check(
        "trades_required_fields", "error",
        "SELECT count(*) FROM raw.trades WHERE trade_id IS NULL OR ts IS NULL "
        "OR symbol IS NULL OR price IS NULL OR size IS NULL OR side IS NULL",
        "no NULLs in any trade column",
    ),
    Check(
        "trades_positive_price_size", "error",
        "SELECT count(*) FROM raw.trades WHERE price <= 0 OR size <= 0",
        "trade price and size are positive",
    ),
    Check(
        "trades_valid_side", "error",
        "SELECT count(*) FROM raw.trades WHERE side NOT IN ('B', 'S')",
        "side is B or S",
    ),
    Check(
        "trades_in_partition", "error",
        f"SELECT count(*) FROM raw.trades WHERE CAST(ts AS DATE) <> {_PARTITION_DATE}",
        "every trade timestamp falls on its file's partition date",
    ),
    Check(
        "quotes_required_fields", "error",
        "SELECT count(*) FROM raw.quotes WHERE ts IS NULL OR symbol IS NULL "
        "OR bid IS NULL OR ask IS NULL",
        "no NULL quote keys or prices",
    ),
    Check(
        "quotes_in_partition", "error",
        f"SELECT count(*) FROM raw.quotes WHERE CAST(ts AS DATE) <> {_PARTITION_DATE}",
        "every quote timestamp falls on its file's partition date",
    ),
    Check(
        "trades_duplicate_ids", "warn",
        "SELECT count(*) - count(DISTINCT trade_id) FROM raw.trades",
        "replayed trades (deduplicated in stg_trades)",
    ),
    Check(
        "quotes_crossed", "warn",
        "SELECT count(*) FROM raw.quotes WHERE bid > ask",
        "crossed quotes, bid > ask (filtered in stg_quotes)",
    ),
    Check(
        "trades_symbol_day_coverage", "warn",
        """
        WITH days AS (SELECT DISTINCT CAST(ts AS DATE) AS d FROM raw.trades),
             syms AS (SELECT DISTINCT symbol FROM raw.trades),
             have AS (SELECT DISTINCT symbol, CAST(ts AS DATE) AS d FROM raw.trades)
        SELECT count(*) FROM (SELECT * FROM days, syms EXCEPT SELECT d, symbol FROM have)
        """,
        "every symbol traded on every day present in the data",
    ),
]


def run_checks(con: duckdb.DuckDBPyConnection, checks: list[Check] = CHECKS) -> list[CheckResult]:
    return [
        CheckResult(c.name, c.severity, int(con.execute(c.sql).fetchone()[0]), c.description)
        for c in checks
    ]


def record_results(con: duckdb.DuckDBPyConnection, results: list[CheckResult]) -> str:
    """Append results to ``raw._dq_results`` so the report can show history."""
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS raw._dq_results (
            run_id VARCHAR, run_at TIMESTAMP, check_name VARCHAR, severity VARCHAR,
            failing_rows BIGINT, passed BOOLEAN, description VARCHAR
        )
        """
    )
    run_id = uuid.uuid4().hex[:12]
    run_at = dt.datetime.now(dt.UTC).replace(tzinfo=None)
    con.executemany(
        "INSERT INTO raw._dq_results VALUES (?, ?, ?, ?, ?, ?, ?)",
        [(run_id, run_at, r.name, r.severity, r.failing_rows, r.passed, r.description)
         for r in results],
    )
    return run_id


def raise_on_errors(results: list[CheckResult]) -> None:
    failed = [r for r in results if r.severity == "error" and not r.passed]
    if failed:
        detail = ", ".join(f"{r.name}={r.failing_rows}" for r in failed)
        raise DataQualityError(f"{len(failed)} blocking data quality check(s) failed: {detail}")


def run_quality_gate(db_path: Path) -> list[CheckResult]:
    """Run, record, and enforce all checks. Raises DataQualityError on any error."""
    with duckdb.connect(str(db_path)) as con:
        results = run_checks(con)
        record_results(con, results)
    raise_on_errors(results)
    return results
