# Claims audit (milestone 3, re-checked 2026-12-24)

Every claim in the README and the exports, with its evidence. Status: **verified** (evidence
checked), **gap** (not delivered or not claimed).

| # | Claim | Evidence | Status |
| --- | --- | --- | --- |
| 1 | Every live change on every Wikimedia wiki is ingested | collector over recentchange, revision-create, page-create; 46.07 events/s and 134 wikis in 10 min (spike section 1); 334 wikis in the local live silver (local `pipeline_metrics.json` `totals.wikis`, 48 h bronze retention) | verified |
| 2 | Usernames, IPs and comments are dropped at ingestion | `stream/sanitize.py`, `parsers/history.py`; `test_privacy.py` scans silver, gold and every export of an end-to-end run fed with names, IPs and comments; review m2 checked exports | verified |
| 3 | Full history of every Wikipedia (2026-10 snapshot, 365 editions, 352.5 GB) | backfill run 43578966431, 10/10 chunks, `pages_<wiki>.parquet` for every wiki in release `data-history-2026-10`; ADR-012 corrects 377 -> 365 | verified |
| 4 | Coverage lag against all Wikipedias | assemble run (release `data-gold`, `reference_set = all`); every export row carries `reference_set` | verified: `site-data` 2026-12-26 07:09 UTC, 357 rows |
| 5 | Coverage depth, demand-without-supply proxy | `rollup/sql/04,05,07`; method.md states the proxy's limits | verified |
| 6 | Update lag | `analysis/update_lag.sql` on the 20-language slice (daily edit series); export `update_lag.json` (20 rows, `reference_set = slice20`), Parquet in `data-gold` | verified for the slice only (all-language daily series not kept) |
| 7 | Live topic tracking across languages | `stream/topics.py` resolves new live articles to items (Wikidata API, 1 rps) and publishes `spreading.json`; local test: 1,362 new articles in 48 h, 124 resolved in 20 calls; resolved nothing from 2026-11-19/30 to 2026-12-18 (HTTP 414, then maxlag; ADR-017); `site-data` 2026-12-24 18:12 UTC: 236 rows | verified (coverage bounded by the per-run call budget and by late item linking) |
| 8 | Backtests with published criteria | `BACKTEST_SQL` (20 items first created 2020-2024 with the most languages), `gold_backtests` in `data-gold` | verified with the assemble run |
| 9 | Same logic on DuckDB and Spark | CI parity test (Spark leg, fixtures with late and duplicate events) | verified |
| 10 | (`full` profile with fallback) | removed with Databricks, ADR-018 | not claimed |
| 11 | Kafka + schema registry, Spark Structured Streaming | 61,873 Avro messages, BACKWARD compatibility checked; Spark bronze 61,873 rows (spike section 9) | verified (local Docker only) |
| 12 | (Lakeflow, Auto Loader, Asset Bundle) | removed, ADR-018 | not claimed |
| 13 | Lineage live event -> export field in Marquez, OpenMetadata | `docs/evidence/marquez_lineage.json`, `openmetadata-lineage.png` | verified (local Docker only) |
| 14 | Metadata completeness >= 95% (CI gate) | `babel metadata build --gate 95` in ci.yml: 100% (162/162) | verified |
| 15 | dbt on DuckDB, Soda, ODCS contracts | runs.jsonl: dbt-duckdb 8/8 tests, Soda 10/10, contracts valid | verified |
| 16 | OpenTelemetry, Prometheus, Grafana | `docs/evidence/grafana.png`, series listed in spike section 9 | verified (local Docker only) |
| 17 | Dagster asset graph | 5 assets materialized (runs.jsonl `dagster_materialize`, 2026-11-14) | verified |
| 18 | Scheduled publishing, failures open an issue | cron every 30 minutes with `BABEL_SCHEDULES=true`; GitHub delivered 1 scheduled run in the first 4 hours (10:05 UTC, success, with a correct fallback to free); the backfill assemble also triggers a publish; issue scripts in `.github/scripts` ; since ADR-016 each publish dispatches the next: 198 runs 2026-12-14..18, median gap 30 min, longest 32 min | verified |
| 19 | Weekly AI report, numbers validated, $0 | `narrate/report.py`: free models only; numbers, language codes and rankings validated; first real run 2026-11-17 (nvidia/nemotron-3-ultra-550b-a55b:free), `report.json` validates against `report_row.schema.json`; weekly from publish.yml | **passed** |
| 20 | Benchmarks measured, not estimated | `docs/benchmarks.md`, every row cites runs.jsonl, the spike or a workflow run; peak memory not measured (stated) | verified |
| 21 | Cost $0 | public repo (unlimited Actions minutes), local Docker; `cost.usd = 0` in metrics | verified |
| 22 | Wikimedia attribution | README Sources, `sources` in every export envelope | verified |
