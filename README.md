# tradelake

A small batch data pipeline for market data:

```
seeded synthetic trades (CSV) + quotes (Parquet)
        │  tradelake ingest      idempotent, per-file, hash-tracked
        ▼
DuckDB  raw.trades / raw.quotes
        │  tradelake dq          blocking errors vs. recorded warnings
        ▼
dbt     staging (dedup, filter) ──► marts: daily OHLCV + VWAP, returns,
        │                                  rolling volatility, quote spreads
        │  dbt tests: unique / not_null / relationships / accepted_values,
        │  2 custom generic tests, 1 singular test, 1 unit test
        ▼
reports/index.html      static report (summary, sparklines, row counts, DQ results)
```

Airflow (`dags/tradelake_daily.py`) runs the same five steps in order:
`land_raw_files → ingest → quality_gate → dbt_build → report`.

## The data is synthetic

Free tick-level trade and quote downloads are rate limited, need accounts, or change
format, so the pipeline runs on a **seeded synthetic dataset** (`tradelake/generate.py`).
Tickers are real (AAPL, MSFT, NVDA, AMZN, GOOGL, JPM, XOM, JNJ). **Prices are not real.**
Each symbol follows a geometric random walk with a fixed annual volatility. The same seed
produces byte-identical files.

The generator also injects known dirty rows so the cleaning logic has real work to do:

- about 0.2% of trades are replayed with the same `trade_id` (an upstream retry);
- about 0.1% of quotes have bid and ask swapped (a crossed market).

## Quick start

```bash
make setup      # .venv with pinned deps (dbt-core 1.12.8, dbt-duckdb 1.11.1, duckdb 2.0.1)
make test       # pytest, then the full pipeline including `dbt build`
open reports/index.html
```

Other targets (`make help`): `data`, `ingest`, `dq`, `dbt-build`, `report`, `pipeline`,
`airflow-setup`, `dag-test`, `clean`.

## Measured results

All numbers below come from the commands shown, run on an Apple M4 laptop (macOS,
Python 3.13.5) on 2026-12-08.

### `make clean && time make test`

```
22 passed, 1 skipped in 12.63s        # pytest (the skip is tests/test_dag.py: no Airflow in .venv)
generated 63 days: 201,592 trade rows (390 replayed duplicates), 403,854 quote rows (428 crossed)
ingest: 126 file(s) loaded (605,446 rows), 0 unchanged file(s) skipped
dq: no blocking failures
Finished running 1 seed, 5 table models, 40 data tests, 1 unit test, 2 view models ... (0.76s)
Done. PASS=49 WARN=0 ERROR=0 SKIP=0
real 0m19.474s
```

### `time make pipeline` (from empty `data/` and `warehouse/`, 3 runs)

| run | wall time |
|---|---|
| 1 | 6.68 s |
| 2 | 7.02 s |
| 3 | 6.84 s |

Step timings printed by run 3: generate 0.36 s, ingest 1.60 s, dq 0.04 s,
dbt build 0.73 s (dbt's own figure, excluding dbt start-up), report 0.04 s. Most of the
rest is Python and dbt process start-up.

Running `make ingest` again on the same files:
`ingest: 0 file(s) loaded (0 rows), 126 unchanged file(s) skipped`.

### Row counts after `make pipeline`

Queried with `duckdb.connect("warehouse/tradelake.duckdb").execute("select count(*) from <table>")`:

| table | rows | note |
|---|---:|---|
| raw.trades | 201,592 | as delivered |
| raw.quotes | 403,854 | as delivered |
| staging.stg_trades | 201,202 | 390 replayed trades removed |
| staging.stg_quotes | 403,426 | 428 crossed quotes removed |
| marts.dim_symbols | 8 | |
| marts.fct_daily_ohlcv | 504 | 8 symbols × 63 trading days |
| marts.fct_daily_returns | 504 | first day per symbol has NULL return |
| marts.fct_rolling_volatility | 496 | 344 rows have a full 20-day window |
| marts.fct_daily_quote_stats | 504 | |

The DuckDB file is 13 MB; the raw files are 20 MB (`ls -la warehouse/`, `du -sh data/raw`).

As a sanity check, the report's latest 20-day annualised volatility is 43.39% for NVDA
(generated with 50%) and 16.84% for JNJ (generated with 15%).

### Airflow: `make dag-test AIRFLOW_VENV=/tmp/airflow-venv`

Airflow 3.1.3 was installed in a separate venv with the official constraints file
(the same command as `make airflow-setup`). Results:

```
tests/test_dag.py: 3 passed in 1.18s          # DagBag import, task order, scheduling guards
airflow dags test tradelake_daily: DagRun Finished ... run_duration=9.63125, state=success
```

## Not run / limitations

- **GitHub Actions** (`.github/workflows/ci.yml`) has not been run: the repo has not been
  pushed. The workflow runs `make setup && make test`, and in a second job
  `make airflow-setup && make dag-test`.
- **Airflow in Docker Compose** was not set up. The DAG was checked locally with
  `airflow dags test` (it runs tasks in-process with SQLite metadata) and not with a
  scheduler and LocalExecutor.
- No real market data. No exchange holidays, auctions, or corporate actions.
- DuckDB allows one writer process at a time, so the DAG sets `max_active_runs=1`. A
  shared, multi-writer warehouse would need Postgres or a cloud warehouse.

## Layout

```
tradelake/            generate.py, ingest.py, quality.py, report.py, __main__.py (CLI)
transform/            dbt project (profiles.yml reads TRADELAKE_DB_PATH)
  models/staging/     stg_trades (dedup), stg_quotes (drop crossed, spread in bps)
  models/marts/       dim_symbols, fct_daily_ohlcv, fct_daily_returns,
                      fct_rolling_volatility, fct_daily_quote_stats (+ unit test)
  tests/generic/      ohlc_consistent, positive   (custom generic tests)
  tests/              assert_volume_matches_staging (singular test)
dags/                 tradelake_daily.py (Airflow 3)
tests/                pytest: generator, ingestion, quality gate, report, end-to-end, DAG
```
