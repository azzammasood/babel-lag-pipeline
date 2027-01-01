# Progress

Resume with: "Continue from docs/PROGRESS.md". All four milestones closed (site published 2026-11-15). Milestone 3 closed 2026-11-15; milestone 2 closed 2026-11-13. Milestone 1 closed 2026-11-11.

## Done
- 2026-11-11 Checkpoint 1a scaffold: uv project, `babel machine`, policy.yml, pre-commit, CI,
  Dependabot, MIT, CLAUDE.md, PLAN, DECISIONS (ADR-001..004). Local lint and tests pass.

- 2026-11-11 Checkpoint 1b spike (docs/spike-report.md): live rate, since depth, dump sizes,
  pageview day, sitelinks, throughput, Databricks Volume + Auto Loader. ADR-005 (Databricks path),
  ADR-006 (backfill window). Oracles frozen in tests/fixtures/oracles/spike.json.
  Sanitizer + privacy test. Review clean after fixes (docs/reviews/m1.md). CI green (6531f78).
- 2026-11-11 Databricks from Actions verified (run 42972554683). **Milestone 1 closed.**
- 2026-11-11 Runner probe: 4 CPU, 15 GB RAM, 88 GB free disk, 87.7 MB/s, lbzip2 50.9 MB/s.
  Repo secrets DATABRICKS_HOST/TOKEN set (owner asked); gh active account now azzammasood.

## Measured (details in docs/spike-report.md)
- Machine: 51.1 GB free, budget 35.8 GB; 16.8 GB RAM; 8 CPUs; Docker 28.0.4 (daemon off).
- Live 46.07 events/s (3 streams), replay ~7.8 days; history 2026-10 676.4 GB (377 Wikipedias 354.6 GB);
  pageviews `user` 2,917 GB since 2011-12 (~2,137 GB since 2015-07, est.); sitelinks 1.9 GB;
  umu.se 11.3 MB/s; Databricks upload 2.6 s/480 KB, Lakeflow 47.1 s full / 24.1 s incremental.

- 2026-11-11 M2 build (commits efa5606, dbca7b5 and later): collector (resumed from Last-Event-ID,
  28,084 events caught up = 46 ev/s, matches spike), parsers (history on DuckDB, ADR-009), Delta
  lake, core SQL + parity fixtures, lineage/metadata/contracts, dbt, Soda, profiles, compose,
  asset bundle, Dagster, publish/cloud workflows, e2e smoke + privacy downstream test (local green).

- 2026-11-11 CI green at 0f469b0 incl. the Spark parity leg (Spark == DuckDB on fixtures),
  completeness 100% (147/147), 13 ODCS contracts valid; asset bundle deployed from CI (cloud.yml).
- Side session `m2-docker-stack` (local_2f40f46a) runs the Docker profiles one at a time; its
  hand-over note goes to the shared notes folder (`m2-docker-stack.md`).

- 2026-11-12/13 **Milestone 2 checkpoint runs (measured):**
  - Slice staged: 72,402,118 article revisions (20 wikis), 5,142,882 sitelinks, 923,931
    pageview rows (2026-11-10); 0 quarantined.
  - `free` publish (`babel profile check --run --want free`): collect -> bronze -> core SQL
    (DuckDB) -> dbt-duckdb (8 tests) -> Soda (10 checks) -> 12 ODCS contracts -> export; all 20
    languages; freshness 247-522 s from newest event to publish.
  - Simulated outage (DATABRICKS_TOKEN invalid): probe HTTP 401 -> `free`, `fallback=true` and the
    reason in every export and in pipeline_metrics.json; 30/30 checks passed. A real overnight
    network loss also fell back correctly (dbt-databricks DNS failure).
  - `full` (BABEL_FULL_STREAM=0): upload to the UC volume, Lakeflow `babel-lake` (bundle-deployed)
    COMPLETED 108 s, UC tags on 9 tables + 81 column comments, dbt-databricks 8/8 tests, export
    from Databricks: **0 differences vs DuckDB on all 20 language rows** (real-data parity).
  - UC lineage (`babel cloud lineage`, data/evidence/uc_lineage_*.json): marts -> gold -> silver
    -> slice volume files; live: mart_live_hourly -> gold -> silver -> bronze -> pipeline
    babel-lake (UC records no file edge for Auto Loader streams; the pipeline reads
    /Volumes/workspace/babel_landing/live).
  - Docker profiles (side session, spike-report section 9): Kafka/registry 61,873 Avro messages,
    Spark Structured Streaming bronze 61,873 rows, Marquez, Grafana, OpenMetadata 18 tables /
    18 lineage edges / 9 glossary terms; evidence in docs/evidence/.

- 2026-11-13 Review (docs/reviews/m2.md): 1 blocker (publish cache growth -> empty export),
  fixed in e2240f5 (vacuum, bounded cache paths, no empty exports, lazy counts); CI green.
- 2026-11-13 Disk cleanup by the parent session (owner asked; C: was down to 4.7 GB): uv cache
  pruned; Delta VACUUM retention 0 on all tables (3.0 GB freed, no time travel); babel-lag
  Compose containers, volumes (kafka, marquez-db, om-db, om-search, prometheus, ivy) and images
  removed, i.e. **Docker volumes reset 2026-11-13** (Marquez/OpenMetadata/Kafka data wiped;
  evidence screenshots kept). Free disk 11.3 GB; local `data/` 7.5 GB (keep <= ~8 GB:
  lake 4.2, staging 1.7, landing 1.4). Disk budget now ~7.9 GB (70% of free); the owner will
  compact Docker's virtual disk.

- 2026-11-13 Marquez re-check (lineage profile only, then removed): every stage now emits lineage
  for every job it runs; Marquez API shows export_live <- gold <- silver <- bronze <- landing
  batches + Kafka topic <- EventStreams, and export_languages <- gold <- silver <- history,
  pageview and sitelink dumps (docs/evidence/marquez_lineage.json, uc_lineage_*.json).
  **Milestone 2 checkpoint holds; milestone 2 closed 2026-11-13.**

- 2026-11-14 Repo `azzammasood/babel-lag-pipeline` made **public** (owner approved; history
  scanned for the Databricks host and token patterns first, gitleaks green).
- 2026-11-14 Repo variable `BABEL_SCHEDULES=true` (owner approved): publish runs at :07 and :37.
  The publish workflow seeds itself (fetches the slice) when the cache holds no dump gold.

- 2026-11-14 **Milestone 3 runs (measured):** backfill of all 365 Wikipedias on Actions
  (run 43578966431: 10/10 chunks, 352.5 GB, 371 job-minutes, 3 h 20 min wall; enwiki 139 GB in
  114 min); assemble on DuckDB (run 43601433544, 19.3 min): 146,750,822 page facts, 88,447,114
  sitelinks, 225,621,573 pageview rows (7 days), 49,771,413 coverage-lag rows, 357 languages,
  17,806,419 reference items; release `data-gold` (reference_set `all`), imported by publish.
  Backtests (2,140 rows; top: Q84263196, 206 languages). Dagster 5 assets materialized;
  Databricks bundle job `babel-refresh` SUCCESS; ADR-012 (365, not 377 Wikipedias).
  Gaps stated in docs/claims-audit.md: update lag, item-level live topic tracking, AI report not
  run (no OpenRouter key).

- 2026-11-14/15 Review m3 (docs/reviews/m3.md): 3 blockers fixed (pageview project codes for 11
  Wikipedias, cadence claim, wiki-count claim); assemble rerun: no Wikipedia without pageviews
  (226,914,481 pageview rows). ADR-013: Databricks publishes the backfill gold too. Scheduled
  publishes succeed; the 2026-11-15 07:44 UTC run published **from `full` (Databricks, no
  fallback), 357 languages, reference set `all`**, freshness 375 s. **Milestone 3 closed.**

- 2026-11-15 **Milestone 4:** design gate settled on Babel Tower (babel-design session, site repo
  `azzammasood/babel-lag-site`); site builds from the `site-data` release (357 languages, depth,
  demand, backtests); pipeline publishes `backtests.json`. Owner approved publishing: GitHub Pages
  enabled, deploy run 43704450125 green (trace + axe gates), live at
  https://azzammasood.github.io/babel-lag-site/ ; the site rebuilds hourly from the release.

- 2026-11-15 Former gaps delivered: update lag on the 20-language slice (published burst rule,
  `update_lag.json`, Parquet in data-gold) and live topic tracking (new articles resolved to
  Wikidata items at 1 rps, `spreading.json`). Only the AI report (no key) remains a gap.

- 2026-11-16 Databricks Free Edition quota exhausted (RESOURCE_EXHAUSTED from 2026-11-15
  evening): publishes fell back to `free` correctly (issue #3 opened by the workflow). ADR-014:
  scheduled runs want `full` every 6 hours only. Site deploys failed meanwhile on the trace gate
  (fallback reason text with hex ids); the site fix is in babel-lag-site c711f01 (pending push by
  the babel-design session, with update lag and live topic tracking on the site).

- 2026-11-17 Close-out: the publish cron fired 3 times in 24 h (GitHub drops scheduled runs), so
  `watchdog.yml` dispatches publish when it is over 40 minutes old (ADR-015). Weekly AI report
  delivered: first real run (free model, $0), numbers, language codes and rankings validated
  (the first draft ranked a language wrongly; rankings now come from lists computed in code),
  `report.json` with its row schema, wired into publish weekly, shown on the site's Weekly
  report page. M2 review notes done: unparseable stream lines quarantined (reason and ref, no
  content), `pageviews` / `events` / `late_events` descriptions match the SQL, `date_range`
  start is the first live window in the same format as the end. `babel clean` (dry run; `--yes`
  for the owner). The fallback issue now closes itself on the next `full` run.
  `BABEL_EDITOR_SALT` set (.env and repo secret); OpenRouter key set.

- 2026-12-13 Health check (4 weeks after close-out): local tests and lint green; publish
  119/119 and site deploy green over the last ~200 runs; CI green. **Databricks `full` has not
  run since 2026-11-15 15:43 UTC**: every Lakeflow update fails with RESOURCE_EXHAUSTED (cannot
  create compute) and the SQL warehouse rejects `SELECT 1`, so the whole Free Edition workspace
  is blocked (account side, not code). Publishes fall back to `free` correctly; issue #3 stays
  open until a `full` run succeeds. Dependabot runs "fail" only because pydantic and dbt-core
  upgrades are unresolvable (dbt pins); its grouped PRs #6 (actions) and #9 (13 Python bumps)
  were merged 2026-12-13 (CI green on main). Fixed: DuckDB 2.0 deprecation (Arrow from a DB-API result made an
  extra copy of every row) in backfill, lake/delta, rollup/analysis, stream/topics.
- 2026-12-14 Live topics were skipped on many publishes from 2026-11-19 and on every sampled one
  from 2026-11-30 (wbgetentities as a GET: 50 encoded non-Latin titles = HTTP 414/431). Now POST; an API error body (maxlag is HTTP 200)
  no longer marks titles as having no item; maxlag waits Retry-After (4 tries), then the run stops
  calling. Verified on run 49218747607: no 414, the stage completes, but Wikidata answered maxlag
  (query-service lag 408-6,811 s, i.e. over maxlag=5 most of the time), so nothing resolved.
- 2026-12-14 Publish cadence: GitHub dropped most crons (watchdog too); 14 h gaps on
  2026-12-13/14. ADR-016: each publish dispatches the next one 30 min after it started. First
  chain step (run 49218747607) waited, saw a cron run queued, and correctly did not dispatch.

- 2026-12-18 Publish chain (ADR-016) holds: 198 runs 2026-12-14 05:00 to 12-18 04:49 UTC, 197
  success (1 running), longest gap 32 min, median 30 min (was up to 14 h). Owner chose no
  `maxlag` on the live-topic reads (ADR-017); a live 50-title bnwiki lookup resolved Q902 and
  Q1354 in one POST.
- 2026-12-24 Pushback review (docs/reviews/2026-12-24.md): live bot rule now flag + group + the
  dumps' name rule; `engines[]` counts successful stages only; `spreading.json` window filled;
  README and claims audit state that every publish since 2026-11-15 is `free` (Databricks
  blocked) and the measured ADR-016 cadence. Tests and lint green.
- 2026-12-26 **Databricks removed (ADR-018, owner's decision):** one free stack, `babel run`; publish,
  watchdog and backfill no longer take `want`; fallback issue script and spike workflow deleted.
- 2026-12-27 **AI features started** (docs/ai-design.md): evaluation rules written first; encoder spike
  run in Actions (52146549871; the first run failed on the `tokenizers` 1.0 API). LaBSE + title
  matching passed (hard recall@10 0.870 vs 0.561 for titles alone); weakest zu 0.543 (ADR-019).
  Marathi's 24.5% unlinked articles are real, not a join fault.
- 2026-12-28 **Weekly report off OpenRouter (ADR-020, owner's decision):** local Qwen3-4B first, then
  Groq (`report.yml`). Trials, not published: run 52234547098 rejected all 6 drafts (a truncated
  number); 52235692936 rejected all 6 (a prompt fault). 52235315463 and 52236698295 passed first time.
  Groq-only test: run 52249918935 passed on the first request (52241402262 failed on a bad key, HTTP
  401). The site accepts the new model names and is live (babel-lag-site 9088396). First published
  report from this chain is due about 2026-12-30.
- 2027-01-01 **AI feature 1, missing-link finder, done:** 6 of 20 languages pass (ha, ms, ig, so, tl, yo);
  3,221 suggestions; they would move median lag by -15.4 to +10.0 days only. Gold in `data-gold`,
  exported by publish. Not on the site yet. Hand check by readers of the languages: open.
- The weekly report of 2026-12-30 was the first published from the local model. Publish failed 4 times
  on 2026-12-31 and 2027-01-01 (GitHub HTTP 500 while replacing exports, which also failed 2 site
  deploys): the upload now retries.
- 2027-01-01 **AI feature 2, time to coverage, done:** the hazard model failed its backtest (ranks
  well, 0.894 against 0.765, but its amounts are off), so only Kaplan-Meier curves, waiting counts
  and the test are published. Not on the site yet.

## Next
- AI feature 3 (theme gap map), then the site pages (docs/ai-design.md), when the owner says so.
- Open choice: a second try at the coverage model, scored on the unused cutoff 2025-10.
- Open question: Urdu's mass creation in March to July 2026 is mostly not bot-flagged and counts as
  human in the core lag measures.
- Maintenance: publish (watchdog-backed), weekly report, hourly site rebuild.

## Owner items
- Databricks is no longer used (ADR-018): the workspace, its token and the repo secrets can be deleted.
- `BABEL_CONTACT_EMAIL` is not set in Actions: accepted by the owner 2026-12-26, not a to-do (the
  User-Agent still carries the repo URL).

- Revoke the Databricks token and delete the OpenRouter key and its repo secret (both were
  pasted in chat; no longer used, ADR-020). Keep Groq on the Free plan.
- Compact Docker's virtual disk (admin). At project end: `uv run babel clean` (dry run), then
  `uv run babel clean --yes` to delete data/ (~7.9 GB) and the Compose stack; then remove .venv.
