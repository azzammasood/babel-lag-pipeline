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

### Feature 1 result (2027-01-01; Actions runs 52254913610 and, decision step only, 53125561432)
Six of 20 languages pass. 3,221 suggestions are listed, in those languages only.

| Language | Judged | Right | Precision (low end) | Recall | Hidden precision | Suggestions | Median lag, days: measured, if linked |
|---|---|---|---|---|---|---|---|
| ha | 1,363 | 1,361 | 0.999 (0.995) | 0.611 | 0.974 | 2,000 | 5,049.1, 5,056.9 |
| ms | 106 | 99 | 0.934 (0.870) | 0.469 | 0.958 | 368 | 2,367.8, 2,368.8 |
| ig | 77 | 72 | 0.935 (0.857) | 0.282 | 0.986 | 87 | 4,390.4, 4,392.0 |
| so (held out) | 73 | 67 | 0.918 (0.832) | 0.528 | 0.907 | 262 | 5,264.7, 5,249.3 |
| tl | 68 | 65 | 0.956 (0.878) | 0.520 | 0.947 | 100 | 2,534.7, 2,537.7 |
| yo (held out) | 56 | 56 | 1.000 (0.936) | 0.392 | 0.980 | 404 | 1,983.7, 1,993.7 |

- **Not reliable:** sw (real precision 0.800 on 245 judged), am (hidden precision 0.538).
- **Not enough evidence:** the other 12, with 0 to 18 judged each. eo looks poor: 1 of 18 right.
- **The links would hardly move measured lag:** -15.4 to +10.0 days on medians of 2,000 to 5,300
  days. The premise that missing links overstate lag is not supported for these languages.
- **The encoder earns its place:** on the real test, recall 0.482 against 0.142 with titles alone
  (precision 0.952 and 0.987). Most suggestions still have the same title as the English article.
- **Read with care:** most judged Hausa cases come from Content Translation. On later Wikidata links
  alone the six languages score 0.917 to 1.000, on 12 to 112 cases each; over all 20 it is 0.856.
- mr: 106 of 24,563 articles have a confident match, and none could be judged.
- Cost: 15.3 runner-hours to encode 7,240,638 titles once (cached, 5.9 GB).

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

### Feature 2 details (fixed 2027-01-01, before any result)
- **Topics:** items with an eligible article anywhere. For language L: topics first written in
  another language. Months are the unit. A topic is at risk in L from its first article, or from
  L's first article if that came later (delayed entry).
- **Question scored:** for a topic L does not have at the cutoff, the chance that L gets it within
  6, 12, 18 and 24 months. The integrated Brier score is the mean over those four points.
- **Baselines, both must be beaten:** per-language Kaplan-Meier by topic age, (a) on all history
  before the cutoff, (b) on the 24 months before it, which follows a language's current pace.
- **Candidates:** a discrete-time hazard model in half-year steps, as a logistic regression or as
  gradient-boosted trees (two sizes). Features at the cutoff: language, topic age, languages that
  have it, languages gained in 3 and 12 months, which of 13 large and the 20 slice Wikipedias have
  it, whether it began in English, the two Kaplan-Meier rates, and L's rate over 12 months.
- **Recipe, the same at every cutoff C:** learn from the topics as they stood at C-24 and C-12
  months, with outcomes up to C only. The candidate is chosen at 2022-10 on 12-month outcomes (to
  2023-10), then scored at 2023-10. That replaces "fit 2021, tune 2022" with no later data.
- **Sampling:** every pair that was covered in the window, plus topics that were not, drawn by a hash
  of the item and weighted back. Languages count equally. Intervals resample items.
- **Stricter calibration:** most 1-year chances are far below 5%, so the 5-point rule alone would
  pass almost any model. **Per language**, estimates are shown only if the model beats both baselines
  (95% interval below 0) and observed / expected coverage is within 0.67 to 1.5 at 12 and 24 months.
  Other languages get the Kaplan-Meier curve only.
- **Published range:** the recipe is replayed at October 2019 to 2024; a language's estimate is
  multiplied by the lowest and highest observed / expected ratio it had. That is the range of its
  own past errors, not a confidence interval, and it never changes which model was chosen.

### Feature 2 result (2027-01-01, Actions run 53140621828)
**The model fails; Kaplan-Meier ships.** No language gets a model estimate. Test at 2023-10, 20
languages, 327 million waiting topic and language pairs, 292,854 covered within 24 months.

| Method | Integrated Brier score | Expected / observed, 24 months | Concordance, 24 months |
|---|---|---|---|
| Logistic hazard model (chosen) | 0.00059 | 0.00110 / 0.00090 | 0.894 |
| Kaplan-Meier, all history | 0.00058 | 0.00181 / 0.00090 | 0.683 |
| Kaplan-Meier, last 24 months | 0.00058 | 0.00139 / 0.00090 | 0.765 |

- **Error:** both baselines beat the model (95% interval of the difference below 0). It beats both
  in one language, bn, whose observed / expected ratio is out of range. Both tree models were worse
  than the logistic one on the tuning cutoff, and no candidate beat Kaplan-Meier there either.
- **Order, not size:** the model ranks which topics come next far better than topic age does, but
  gets the amounts wrong. It expects 13 to 45 times too much in am, so and zu at 24 months.
- **Likely cause, not tested:** the penalty in the logistic fit pulls every language's level towards
  the average, and the weighting leaves small languages few effective events. The test cutoff has
  now been used, so a repaired model needs an unused one: 2025-10, scored to 2026-10.
- The 5-point decile rule was met, which shows how little it asks of chances this small.
- **Curves are descriptions, not forecasts:** a language's pace changes a lot between years. Their
  intervals cover counting error only.
- **Urdu:** 428,864 of its articles date from March to July 2026, and 246,451 of them carry no bot
  flag (June alone: 175,732, with 6,069 flagged). Its "last 24 months" curve reflects that burst.

## Feature 3: theme gap map
Starts only if feature 1 or 2 ships. Fixed seeds; themes must be stable (adjusted Rand index
>= 0.6 over 5 seeds) and names must use words found in the members' labels.

### Feature 3 details (fixed 2027-01-01, before any result)
- **Topics:** items with an eligible article anywhere and an English article that has a short
  description ("Species of beetle"), from the English `page_props` dump (CC BY-SA 4.0). Numbers and
  brackets that hold numbers are removed, so themes do not follow dates. Disambiguation pages are
  left out. Topics without an English description are not on the map; the share is published.
- **Themes:** LaBSE vectors of the distinct descriptions (the encoder of ADR-019), reduced to 64
  principal components, then k-means weighted by topics, for k = 12, 16, 24, 32 and 48 with 5 seeds.
- **Pass:** the map uses the largest k whose mean adjusted Rand index between seeds, on a sample of
  topics, is at least 0.6. If none reaches it, no map is published. The seed closest to the others is
  used. A theme is shown only if its members overlap by half or more (Jaccard, mean over the
  other seeds); the topics of the rest are counted as "no stable theme".
- **Names are made by code, not by a model:** the three most distinctive words, each found in at
  least 5% of the theme's own descriptions. No two themes may share a name.
- **Measures per theme and language:** share of topics covered, that share against the language's
  share over all themed topics, median lag as in the core measure (left empty below 30 topics),
  and the views in all languages, over 7 days, of topics the language has no article for.
- Counts are complete, not sampled, so they carry no interval; the uncertainty is in the grouping.

## Running it
$0, no API. Models are pinned by revision and SHA-256; outputs cached as Parquet keyed by (model
hash, input hash). A separate workflow, never the publish chain.

## Changes after results
- 2027-01-02, feature 3: example topics are the three nearest a theme's centre, no longer the most
  viewed of the nearest 200, which favoured sensational articles. A theme without a common word is
  called "mixed, no common words". Themes, counts and measures did not change.
- 2027-01-01, feature 1: when two articles of a language claim one item, only the better-scored one
  is listed (4 of 3,225 listed suggestions removed). Test results did not change.
