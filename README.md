# Babel Lag (pipeline)

**When the world learns something new, how long until it reaches each language on Wikipedia,
and which languages stay in the dark?**

Babel Lag measures, for every Wikidata topic, when each Wikipedia language edition got its
article, how long it waited after the first language (coverage lag), how deep the article is
(coverage depth), and how much reader interest a language leaves unserved (demand without
supply). On the 20-language slice it also measures update lag: how fast languages follow an
edit burst. A live layer follows every change to every Wikimedia wiki and tracks topics as they
spread to new languages. Lag is measured
on Wikipedia only and says nothing about other media in a language.

Third project after Roshni and Keystone. Costs $0. Non-commercial. MIT.

## Sources (attribution)
All data comes from the Wikimedia Foundation. Thank you, Wikimedia and its editors.
- **EventStreams** (recentchange, revision-create, page-create): every live change.
- **MediaWiki history dumps** (2026-10 snapshot, CC0): every revision since 2001.
- **Pageview complete dumps** (`user` agent, CC0): human pageviews per article and day.
- **Wikidata `wb_items_per_site`** (CC0): which article in which language is which topic.
Bulk files come from the ftp.acc.umu.se mirror, at most 2 downloads at a time, with a
descriptive User-Agent ([config/policy.yml](config/policy.yml)).

## Method and limits
[docs/method.md](docs/method.md). In short:
- an article's creation time is its earliest surviving revision;
- redirects, deleted pages and bot-created pages are excluded;
- coverage lag is the gap to the topic's first article in the reference set: 20 languages in
  milestone 2, all 365 Wikipedias after the backfill. Every row says which.

Bots are excluded by flag, bot group and the dumps' name rule; reverted edits are excluded
where the history marks them (the live stream has no revert signal). The demand measure is a stated proxy: views elsewhere of topics a
language lacks, not searches in that language.

## Privacy
- Editor names, IP addresses and comments are dropped at ingestion
  ([sanitize.py](src/babel_lag/stream/sanitize.py), [history parser](src/babel_lag/parsers/history.py)).
- A salted hash exists only for distinct counts and is never published.
- Every export is an aggregate by language, topic, wiki or time.
- A test runs the pipeline on events carrying names, IPs and comments, then scans every silver
  and gold table and every export for them.

## Architecture
Production runs on GitHub Actions at $0. A local Docker stack runs the same logic on Kafka and Spark.

| Layer | Production (GitHub Actions) | Local stack (Docker) |
| --- | --- | --- |
| Live ingestion | async SSE collector, catching up with `since` | same collector -> Kafka (KRaft) + schema registry (Avro) |
| Lakehouse | delta-rs Delta tables | Spark Structured Streaming -> Delta |
| Core logic | DuckDB ([rollup/sql](src/babel_lag/rollup/sql)) | Spark SQL, same files |
| Models | dbt-duckdb | |
| Quality | dbt tests, Soda Core, ODCS contracts (datacontract-cli) | |
| Lineage and catalog | static metadata export | OpenLineage -> Marquez, OpenMetadata |
| Observability | `pipeline_metrics.json` | OpenTelemetry -> Prometheus -> Grafana |
| Orchestration | each publish dispatches the next about 30 minutes after it started; cron and a watchdog as backstops, since GitHub dropped most scheduled runs | Dagster asset graph |

Parity: a CI test proves DuckDB and Spark give identical outputs on fixtures with late and
duplicate events. Databricks was part of the project until 2026-12-26 and was removed (ADR-018).

## What produced the current data
Each export (`site-data` pre-release) carries the `run_id` and version that produced it.
`pipeline_metrics.json` lists only engines that ran successfully, with versions and last
successful use; a failed attempt is not listed as a use.

Tools with evidence of real work:
- **Run log:** `data/telemetry/runs.jsonl`.
- **Marquez:** [marquez_lineage.json](docs/evidence/marquez_lineage.json).
- **OpenMetadata and Grafana:** [screenshots](docs/evidence).
- **Docker profiles:** [spike report section 9](docs/spike-report.md).

The weekly AI report (`babel report`) is written by an open model (Qwen3-4B) on the Actions runner,
with Groq's free plan as the fallback (ADR-020); reports up to 2026-12-23 came from free models on
OpenRouter. It is published as `report.json` and on the site's Weekly report page, labelled AI-written. Every
number, language code and ranking in it is checked against facts computed by the pipeline; a
text that fails is not published (docs/method.md).

The missing-link finder (`babel links`) suggests Wikidata items for articles that have none, with an
open multilingual model (LaBSE) on the Actions runners. Tested against links added later and
recorded translations, it passed in 6 of 20 languages; the rest are published as not reliable or
not enough evidence ([design and results](docs/ai-design.md)).

Time to coverage (`babel coverage`) publishes survival curves per language. A hazard model was also
tried, but it lost to those curves in its backtest, so its estimates are not published.

## Benchmarks
[docs/benchmarks.md](docs/benchmarks.md):
- DuckDB rolls up 72.4 M revisions in 104 s on a laptop.
- The backfill of all 365 Wikipedias (352.5 GB) runs on GitHub-hosted runners.

## Run it
```
uv sync --all-groups
uv run babel dumps slice                          # 20-language slice (stream and delete)
uv run babel run --dumps
uv run babel backfill plan                        # chunks for .github/workflows/backfill.yml
```
Docs:
- **Decisions:** [docs/DECISIONS.md](docs/DECISIONS.md).
- **Progress:** [docs/PROGRESS.md](docs/PROGRESS.md).
- **Feasibility:** [docs/spike-report.md](docs/spike-report.md).
- **Reviews:** [docs/reviews](docs/reviews).
- **Claims audit:** [docs/claims-audit.md](docs/claims-audit.md).

Corrections: open an issue.
