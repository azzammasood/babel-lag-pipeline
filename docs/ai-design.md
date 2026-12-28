# AI features: evaluation design

Written 2026-12-27, before any model ran. Changes after a result is seen are logged at the end.

Theme: open models on CPU in GitHub Actions, scored against known Wikidata links and against what
Wikipedia did later. The model proposes, code decides. Inputs are titles, Wikidata labels and
descriptions, and links; never editor data.

## Why
Coverage lag joins articles to Wikidata items, so an article without an item is invisible to it.
In the 20-language slice (history 2026-10, sitelinks dump of November 2026) 77,533 of the live,
human-created articles have no item (2.79%): mr 24.5%, so 11.4%, sw 6.5%, ha 6.1%, cy 0.03%.

Checked for Marathi (24,563 articles): the join is not at fault. A 20-article sample asked of
mr.wikipedia.org had no item for any of the 20 (2026-12-27); normalising titles (NFC, zero-width
characters, case) recovers none; the 24,156 sitelinks without an article are other namespaces
(24,015). 88% were created in 2020-2022 and the sampled titles are mostly villages. Many may have
**no counterpart in any language**: "no match" is a valid, expected answer.

## Languages
Size tiers count live articles in the slice: high >= 200,000 (ur, ms, eo, cy, el); mid
50,000-199,999 (ta, bn, hi, sw, te, ha, mr, pa, ig, tl); low < 50,000 (yo, ne, am, so, zu).
**Held out of all tuning** (thresholds, features, text format): el, te, yo, so. Every metric is
reported per language, family and tier, with the held-out group separate. Weak results are shown.

## Spike (choose the encoder)
- Queries: known links, human-created live articles whose item has an English article; up to 200
  per language, half created since 2025 (`tests/fixtures/ai_sample.parquet`, frozen, committed).
- Pool: the English titles of all sampled items plus 50,000 other English articles. Titles only,
  so descriptions cannot give the true item away.
- **Hard queries**: the title, romanised and case-folded, differs from the English title. Equal
  titles need no model. Decisions use hard queries only.
- Methods: `title` (character n-grams of romanised titles, the baseline), LaBSE,
  multilingual-e5-small, and each model fused with the baseline (reciprocal rank, k = 60, fixed).
- Metrics: recall at 1 and 10, 95% bootstrap intervals (resampled within language), titles per
  second, peak memory, bytes on disk.
- **Pass:** a method that uses a model beats the baseline on hard recall@10, with the paired 95%
  interval above 0, overall and in the low tier. If two pass and their paired interval includes
  0, the faster wins. If none passes, stop feature 1's embedding step.
- Limits: a retrieval test against English only, on articles somebody already linked, in a pool
  smaller than Wikidata. It ranks encoders; it does not measure feature 1's precision.

### Spike result (2026-12-27, Actions run 52146549871, ADR-019)
Passed: LaBSE + title. Hard recall@10 (2,739 queries, 53,896 titles):

| Slice | n | title | e5-small | e5 + title | LaBSE | LaBSE + title |
|---|---|---|---|---|---|---|
| All | 2,739 | 0.561 | 0.636 | 0.743 | 0.835 | **0.870** |
| High tier | 699 | 0.496 | 0.687 | 0.724 | 0.856 | 0.875 |
| Mid tier | 1,461 | 0.606 | 0.677 | 0.798 | 0.875 | 0.911 |
| Low tier | 579 | 0.525 | 0.473 | 0.627 | 0.710 | 0.762 |
| Held out | 518 | 0.618 | 0.683 | 0.772 | 0.826 | 0.867 |

Weakest with LaBSE + title: zu 0.543 (n 127), so 0.723 (101), cy 0.743 (109), yo 0.750 (40),
sw 0.781 (64). e5-small alone is worse than title matching in the low tier. Every language:
`docs/evidence/ai_encoder_spike.json`.

## Feature 1: missing-link finder
- Two backtests. (a) Hide known links and recover them, with unlinkable queries mixed in (true
  item removed from the pool), so abstaining is scored. (b) Freeze the November 2026 sitelinks
  (dump SHA-256 `1c57dc62...`), predict for its unlinked articles, score against links in later
  dumps. A later link counts whether to an existing item (match) or a new one (correct "none").
- Hand check: 100 proposals drawn at random within tiers, labelled before their scores are seen.
- **Pass, per language:** precision of published candidates >= 0.90 with the lower 95% bound
  >= 0.80, on at least 50 judged candidates. Otherwise the language is shown as "not reliable" and
  gets no corrected lag. Recall is reported, with no minimum.
- Candidates are published with evidence and never merged into gold. Measured and corrected lag
  stand side by side.

### Feature 1 details (fixed 2026-12-28, before any finder result)
- **Queries:** every live, human-created article of the 20 languages without an item in the frozen
  November sitelinks, plus up to 1,500 known links per language (half created since 2025).
- **Pool:** items with a live English article (about 7 million), limited to item ids that existed in
  November. Articles whose topic has no English article cannot be matched; that is a stated limit.
- **Retrieval:** in 24 shards, the 10 best by LaBSE cosine and the 10 best by romanised title.
- **Rule in code:** an item that already has an article in that language is never proposed.
- **Score:** logistic regression on the cosine, the title score, their margins over the next
  candidate, the best excluded candidate's lead, whether numbers agree, and whether the English
  article is older. Fitted on known links of the 16 tuning languages only.
- **Hidden test:** for half of the known links (by hash) the true item is removed, so the right
  answer is "none". The cut-off is the lowest score with precision >= 0.95 on the tuning languages
  (cross-validated) and never below 0.5, above the 0.90 target because real unlinked articles are
  likely harder.
- **Real test (the one that decides):** unlinked articles whose answer is known from outside:
  (1) Content Translation's public record of the English source article; (2) articles that Wikidata
  linked after the November dump, to an older item (a match) or a newer one (right answer "none").
  Only article titles are kept from Content Translation; other namespaces are dropped on arrival.
- **Pass, per language, all of:** at least 50 published candidates judged by the real test;
  precision >= 0.90 with the lower 95% Wilson bound >= 0.80; and precision >= 0.90 on the hidden
  test, because translations alone contain no "none" cases. Fewer than 50 judged is reported as
  "not enough evidence", not as a pass.
- **Not done:** shared links and categories (needs the link tables of every wiki), and the hand check
  (needs readers of these languages); both are open.

## Feature 2: time to coverage
- Event: an item gets its first eligible article in language L. Clock: from the item's first
  article anywhere. Right-censored at the cutoff. Features use only facts dated before it.
- Cutoffs (UTC): fit 2021-10-31, tune 2022-10-31, **test 2023-10-31**, scored at 1 and 2 years
  (to 2025-10-31). The test cutoff is used once. 5-year figures are Kaplan-Meier only.
- **Pass:** a model ships if it beats per-language Kaplan-Meier on the integrated Brier score with
  the paired 95% interval below 0, and each decile of predicted 1-year probability is within
  5 points of the observed share. Otherwise Kaplan-Meier ships.
- Bias stated on the page: the dump has current titles, links and redirects; deleted pages are
  excluded, so past coverage is seen through what survived.

## Feature 3: theme gap map
Starts only if feature 1 or 2 ships. Fixed seeds; themes must be stable (adjusted Rand index
>= 0.6 over 5 seeds) and names must use words found in the members' labels.

## Running it
$0, no API. Models are pinned by revision and SHA-256; outputs cached as Parquet keyed by (model
hash, input hash). A separate workflow, never the publish chain.

## Changes after results
None yet.
