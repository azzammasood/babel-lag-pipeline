# Method

Lag is measured on Wikipedia only and says nothing about other media in a language.

## Units
- **Item**: a Wikidata item with at least one Wikipedia sitelink (`wb_items_per_site`).
- **Article**: a namespace-0 page of a Wikipedia, joined to its item through (wiki, title with
  underscores). Titles of the history dump are current titles.

## Coverage lag (core metric, `rollup/sql/04_gold_coverage_lag.sql`)
- Creation time of an article = timestamp of its earliest revision in the history dump.
- Excluded: redirects (current `page_is_redirect`), deleted pages, and pages whose first revision
  was made by a bot (bot-created stubs). Bots = `event_user_is_bot_by` non-empty (group or name).
- For each item, the reference start is the earliest eligible creation across the reference set;
  lag for language L = L's creation minus that start. Ties: every tied language counts as first.
- Reference set: the 20-language slice in milestone 2 (ADR-007); all Wikipedias from milestone 3.
- Per language: items covered, items first, and the median lag over items in 2+ languages that L
  covered after another language (`05_gold_language_lag.sql`).

- Reference set: `slice20` (milestone 2, 20 languages) or `all` (every Wikipedia, the
  backfill); every published row carries `reference_set`.

## Coverage depth (`04`, `05`)
- For each item and language: the current article size (bytes of the latest revision) divided by
  the size of the item's first article. Per language: the median over items it covered after
  another language. A ratio below 1 means shorter articles than the first language's.

## Demand (`06_gold_item_pageviews.sql`, `07_gold_language_demand.sql`)
- Human pageviews (`user` agent files of pageview_complete), access types summed, per item,
  language and day (1 day in the slice, 7 days in the backfill assemble). Views of redirect
  titles are not attributed (limit).
- **Demand without supply (proxy):** for language L, the views, in all languages, of reference
  items L has no eligible article for. It measures interest in topics L does not cover, not
  searches made in L (Wikimedia publishes no per-language search logs). Published next to
  `reference_views`, the views of all reference items.

## Backtests (`backfill.assemble`, all)
Criteria, fixed before looking at results: the 20 items whose first eligible article was created
between 2020-01-01 and 2024-12-31 (UTC) and that have the most languages today (ties by item id);
for each, every language's creation lag. Published as `gold_backtests`.

## Update lag (`rollup/sql/analysis/update_lag.sql`, 20-language slice)
Fixed before looking at results:
- **Daily series:** human (not bot), non-reverted article edits per page and day, 2024-11-01..2026-10-31.
- **Burst:** a day with at least 5 such edits and at least 3x the page's median active-day count
  in that window.
- **Event:** a multi-language item's first burst in any language in 2025-11-01..2026-10-31.
- **Per language L** (only items whose L article predates the event): the event is *led* when L
  bursts on its start day, *followed* when L bursts within 30 days after it, otherwise not
  updated. Published per language: events, led, followed, the share updated within 30 days, and
  the median follow lag in days over followed events.
- **Limit:** daily series exist only for the 20 slice languages (the all-language backfill keeps
  page-level facts), so `reference_set = slice20`. Follow counts are small: read each median with
  its `items_followed`.

## Live topic tracking (`stream/topics.py`)
- New articles: live `page-create` events in the article namespace, not bots, not redirects, on
  the 365 Wikipedias, in the last 48 hours of event time.
- Each is resolved to its Wikidata item (`wbgetentities`, 50 titles per call, 1 call per second,
  POST, no `maxlag` on these reads (ADR-017), at most 150 calls per run). Items are often linked hours after an article appears,
  so a miss is retried every 3 hours while the article is in the window.
- Published (`spreading.json`): items with new articles in 2 or more languages in the window, each
  language's creation time and its lag in hours after the first. An empty table is a valid
  answer (nothing spreading right now). Limit: articles whose item is linked after 48 hours, or
  beyond the per-run call budget, are missed.

## Live layer (`01_silver_live_events.sql`, `02_gold_live_activity.sql`)
- Events from `recentchange`, `revision-create` and `page-create` for every wiki, sanitized at
  ingestion (no usernames, IPs, comments; titles only in namespace 0 and never for log events).
- Duplicates dropped on the event id (earliest arrival). Late events: older than the per-stream
  watermark of earlier batches minus 600 s (ADR-011); counted apart.
- 15-minute event-time windows: on-time events, bot events (`bot` flag), human article edits
  (recentchange `edit`/`new` in namespace 0, not bots: the `bot` flag, the `bot` group, or the
  dumps' name rule `bot([^a-z]|$)`, applied at ingestion before the name is dropped), new articles (page-create, namespace 0,
  not bots, not redirects). Reverted edits are excluded from lag measures that use revisions
  (history `revision_is_identity_reverted`); the live layer has no revert signal yet.

## Weekly report (`narrate/report.py`)
- An AI model writes a short summary once a week from facts the pipeline computes from
  `languages.json` and `pipeline_metrics.json`: the six languages largest by covered items, the
  three shortest and three longest median lags among languages with at least 10,000 covered
  items, the language count and the live event total. The model computes nothing.
- $0 (ADR-020): an open model (Qwen3-4B) runs on the GitHub Actions runner; Groq's free plan is
  asked only if no local draft passes the checks, at most 2 requests a run. The export names the
  model that wrote the text.
- Checks before publishing: every number must be a fact of the language named last, or a global
  fact (as given, rounded or with thousands commas); every language must carry its official name
  and code (`config/language_names.json`) and be in the facts; a ranking word (largest,
  shortest, longest, most, leads ...) is allowed only in a sentence that names one of the three
  lists and ranks only languages on it. Found on the first run: a model, given all 357 rows,
  called a language the "smallest median lag" when it was not; hence the precomputed lists.
- A failing text is not cached or published (the last published report stays, with its
  `facts_date`); the export carries `ai_generated` and the model. Numbers written in words and
  ordinal ranking words (first, second, ahead of ...) are rejected the same way.
- Unparseable stream lines go to `data/quarantine/stream/` with the reason, the SSE id or batch
  file and the size, never the line itself (it may hold a username or IP).

## Missing-link finder (`links/`, 20-language slice)
- Coverage lag cannot see an article that has no Wikidata item. For those, a multilingual encoder
  (LaBSE) and romanised titles propose an item that has an English article; code drops items the
  language already covers, scores the rest and keeps confident ones.
- Published as suggestions with evidence (`link_candidates.json`), only for languages that passed
  pass marks fixed beforehand (`link_languages.json`; every test in `link_eval.json`). They are
  never merged into the lag measures. Design, results and limits: `docs/ai-design.md`.

## Time to coverage (`coverage/`, 20-language slice)
- Kaplan-Meier curves: of topics first written in another language, the share with an article here
  6 to 60 months after the topic's first article anywhere (`coverage_curves.json`), on all history
  and at the pace of the last 24 months. Topics still waiting count as censored.
- A hazard model was backtested from October 2023 and failed its pass marks, so it publishes no
  estimates: the chances in `coverage_estimates.json` are empty, the counts of waiting topics are
  exact, and the full test is in `coverage_eval.json`. Results and limits: `docs/ai-design.md`.
- Mass creation by accounts without the bot flag counts as human. Urdu in March to July 2026 is the
  clearest case, and it affects every Urdu measure that covers those months.

## Privacy
Editor names and IPs are dropped at ingestion; a salted hash (`BABEL_EDITOR_SALT`) exists only
for distinct counts and is never exported. Exports are aggregates by language, item, wiki and time.
A test runs the pipeline on events carrying names, IPs and comments and scans every silver, gold
and export file for them.
