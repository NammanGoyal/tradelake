"""Load raw CSV/Parquet partitions into the DuckDB ``raw`` schema.

Design:
- Files are discovered from a Hive-style layout: ``<dataset>/date=YYYY-MM-DD/<file>``.
- Every loaded row keeps ``_source_file`` (path relative to the raw root) and
  ``_ingested_at`` so any warehouse row can be traced back to the file it came from.
- Loading is idempotent per file: the file's rows are deleted and re-inserted inside
  one transaction, and ``raw._ingest_log`` stores the file's SHA-256 so an unchanged
  file is skipped on the next run. Re-running the pipeline never double counts.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

import duckdb

# Column contracts for each dataset. Order matters for CSV: it must match the header.
SCHEMAS: dict[str, dict[str, str]] = {
    "trades": {
        "trade_id": "VARCHAR",
        "ts": "TIMESTAMP",
        "symbol": "VARCHAR",
        "price": "DOUBLE",
        "size": "BIGINT",
        "side": "VARCHAR",
    },
    "quotes": {
        "ts": "TIMESTAMP",
        "symbol": "VARCHAR",
        "bid": "DOUBLE",
        "ask": "DOUBLE",
        "bid_size": "BIGINT",
        "ask_size": "BIGINT",
    },
}
SUPPORTED_SUFFIXES = {".csv", ".parquet"}
_PARTITION_RE = re.compile(r"^date=(\d{4}-\d{2}-\d{2})$")


@dataclass(frozen=True)
class RawFile:
    path: Path
    rel_path: str  # stored in _source_file; relative so the warehouse is portable
    dataset: str
    partition_date: dt.date


@dataclass(frozen=True)
class IngestResult:
    rel_path: str
    dataset: str
    rows: int
    skipped: bool


def parse_partition_date(dirname: str) -> dt.date:
    """``'date=2026-07-01'`` -> ``date(2026, 7, 1)``; anything else is an error."""
    m = _PARTITION_RE.match(dirname)
    if not m:
        raise ValueError(f"not a date partition directory: {dirname!r}")
    return dt.date.fromisoformat(m.group(1))


def discover_files(raw_root: Path) -> list[RawFile]:
    """Find every loadable file under ``raw_root``, sorted for deterministic loads."""
    found: list[RawFile] = []
    for path in sorted(raw_root.rglob("*")):
        if not path.is_file() or path.suffix not in SUPPORTED_SUFFIXES:
            continue
        rel = path.relative_to(raw_root)
        if len(rel.parts) != 3:
            raise ValueError(f"expected <dataset>/date=YYYY-MM-DD/<file>, got {rel}")
        dataset, partition, _ = rel.parts
        if dataset not in SCHEMAS:
            raise ValueError(f"unknown dataset {dataset!r} in {rel}")
        found.append(RawFile(path, rel.as_posix(), dataset, parse_partition_date(partition)))
    return found


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def ensure_raw_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    for dataset, cols in SCHEMAS.items():
        col_sql = ", ".join(f"{name} {typ}" for name, typ in cols.items())
        con.execute(
            f"CREATE TABLE IF NOT EXISTS raw.{dataset} ("
            f"{col_sql}, _source_file VARCHAR NOT NULL, _ingested_at TIMESTAMP NOT NULL)"
        )
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS raw._ingest_log (
            source_file VARCHAR PRIMARY KEY,
            dataset     VARCHAR NOT NULL,
            sha256      VARCHAR NOT NULL,
            row_count   BIGINT  NOT NULL,
            ingested_at TIMESTAMP NOT NULL
        )
        """
    )


def _select_sql(raw: RawFile) -> str:
    """A SELECT that reads one file and casts it to the dataset contract."""
    cols = SCHEMAS[raw.dataset]
    path = str(raw.path).replace("'", "''")
    if raw.path.suffix == ".csv":
        col_map = ", ".join(f"'{n}': '{t}'" for n, t in cols.items())
        reader = f"read_csv('{path}', header = true, columns = {{{col_map}}})"
    else:
        reader = f"read_parquet('{path}')"
    projection = ", ".join(f"CAST({n} AS {t}) AS {n}" for n, t in cols.items())
    return f"SELECT {projection} FROM {reader}"


def load_file(con: duckdb.DuckDBPyConnection, raw: RawFile, force: bool = False) -> IngestResult:
    """Load one file. Skips it when the same bytes were already loaded."""
    digest = file_sha256(raw.path)
    prev = con.execute(
        "SELECT sha256, row_count FROM raw._ingest_log WHERE source_file = ?", [raw.rel_path]
    ).fetchone()
    if prev and prev[0] == digest and not force:
        return IngestResult(raw.rel_path, raw.dataset, prev[1], skipped=True)

    con.execute("BEGIN TRANSACTION")
    try:
        con.execute(f"DELETE FROM raw.{raw.dataset} WHERE _source_file = ?", [raw.rel_path])
        con.execute(
            f"INSERT INTO raw.{raw.dataset} "
            f"SELECT *, ? AS _source_file, now()::TIMESTAMP AS _ingested_at "
            f"FROM ({_select_sql(raw)})",
            [raw.rel_path],
        )
        rows = con.execute(
            f"SELECT count(*) FROM raw.{raw.dataset} WHERE _source_file = ?", [raw.rel_path]
        ).fetchone()[0]
        con.execute(
            "INSERT OR REPLACE INTO raw._ingest_log VALUES (?, ?, ?, ?, now()::TIMESTAMP)",
            [raw.rel_path, raw.dataset, digest, rows],
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return IngestResult(raw.rel_path, raw.dataset, rows, skipped=False)


def ingest(raw_root: Path, db_path: Path, force: bool = False) -> list[IngestResult]:
    """Load every file under ``raw_root`` into the warehouse at ``db_path``."""
    files = discover_files(raw_root)
    if not files:
        raise FileNotFoundError(f"no .csv/.parquet files under {raw_root}")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(db_path)) as con:
        ensure_raw_schema(con)
        return [load_file(con, f, force=force) for f in files]
