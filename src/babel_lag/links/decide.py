"""Code decides (docs/ai-design.md, feature 1): eligible candidates, a small scoring model fitted on
hidden known links, the cut-off, both tests, and what the accepted links would do to measured lag.

Writes `gold_link_languages`, `gold_link_candidates` and `gold_link_eval` as Parquet.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from babel_lag.links import HELD_OUT, OUT, SNAPSHOT
from babel_lag.links.retrieve import model as encoder_spec

CV_PRECISION = 0.95  # cut-off target on hidden links of the tuning languages
PASS, PASS_LOW, PASS_N = 0.90, 0.80, 50
TIERS = {
    "high": ("urwiki", "mswiki", "eowiki", "cywiki", "elwiki"),
    "mid": ("tawiki", "bnwiki", "hiwiki", "swwiki", "tewiki", "hawiki", "mrwiki", "pawiki",
            "igwiki", "tlwiki"),
    "low": ("yowiki", "newiki", "amwiki", "sowiki", "zuwiki"),
}  # fmt: skip
FAMILIES = {
    "Indo-Aryan": ("urwiki", "bnwiki", "hiwiki", "mrwiki", "newiki", "pawiki"),
    "Dravidian": ("tawiki", "tewiki"),
    "Niger-Congo": ("swwiki", "yowiki", "igwiki", "zuwiki"),
    "Afro-Asiatic": ("amwiki", "hawiki", "sowiki"),
    "Austronesian": ("mswiki", "tlwiki"),
    "Other": ("elwiki", "cywiki", "eowiki"),
}
FEATURES = ("cos", "lex", "cos_margin", "lex_margin", "lead_over_taken", "digits_differ",
            "english_older")  # fmt: skip

# A taken item (it already has an article in this language) is never proposed. A hidden link's own
# item is free again; a removed one (right answer "none") is dropped as if it did not exist.
PAIRS_SQL = """
WITH c AS (
  SELECT c.q, c.item_id, c.cos, c.lex,
         l.item_id IS NOT NULL AND c.item_id IS DISTINCT FROM q.item_id AS taken
  FROM candidates c JOIN queries q USING (q)
  LEFT JOIN linked l ON l.wiki = q.wiki AND l.item_id = c.item_id
  WHERE NOT (q.removed AND c.item_id = q.item_id)
), t AS (
  SELECT q, max(cos) AS taken_cos FROM c WHERE taken GROUP BY q
), f AS (
  SELECT *, row_number() OVER (PARTITION BY q ORDER BY cos DESC, item_id) AS rc,
         row_number() OVER (PARTITION BY q ORDER BY lex DESC, item_id) AS rl
  FROM c WHERE NOT taken
), m AS (
  SELECT q, max(cos) FILTER (rc = 1) AS c1, max(cos) FILTER (rc = 2) AS c2,
         max(lex) FILTER (rl = 1) AS l1, max(lex) FILTER (rl = 2) AS l2
  FROM f GROUP BY q
)
SELECT f.q, f.item_id, f.cos, f.lex,
       f.cos - CASE WHEN rc = 1 THEN coalesce(c2, 0) ELSE c1 END AS cos_margin,
       f.lex - CASE WHEN rl = 1 THEN coalesce(l2, 0) ELSE l1 END AS lex_margin,
       f.cos - coalesce(taken_cos, 0) AS lead_over_taken,
       CAST(p.created_at < q.created_at AS INTEGER) AS english_older,
       q.page_title, p.title
FROM f JOIN m USING (q) JOIN queries q USING (q) JOIN pool p ON p.item_id = f.item_id
LEFT JOIN t USING (q)
WHERE rc <= 5 OR rl <= 5
ORDER BY f.q, f.item_id
"""

# The answers known from outside. An answer is an item, or NULL for "none in the pool".
ANSWERS_SQL = """
WITH a AS (
  SELECT q.q, t.source, coalesce(t.item_id, p.item_id) AS item_id
  FROM truth t JOIN queries q ON q.wiki = t.wiki AND q.page_title = t.page_title
                             AND q.kind = 'unlinked'
  LEFT JOIN pool p ON t.source = 'cx' AND p.title = t.en_title
  WHERE t.source = 'later' OR p.item_id IS NOT NULL
)
SELECT a.q, a.source, CASE WHEN o.item_id IS NOT NULL AND l.item_id IS NULL THEN a.item_id END
FROM a JOIN queries q USING (q)
LEFT JOIN pool o ON o.item_id = a.item_id
LEFT JOIN linked l ON l.wiki = q.wiki AND l.item_id = a.item_id
"""

LAG_SQL = """
WITH extra AS (
  SELECT c.wiki, c.item_id, c.created_at, f.first_created_at
  FROM accepted c JOIN item_first f USING (item_id)
), rows AS (
  SELECT wiki, created_at, first_created_at, false AS added FROM lag_base
  UNION ALL
  SELECT wiki, created_at, first_created_at, true FROM extra
)
SELECT wiki, median(d) FILTER (NOT added), median(d)
FROM (SELECT wiki, added, (epoch(created_at) - epoch(first_created_at)) / 86400.0 AS d FROM rows)
WHERE d > 0 GROUP BY wiki
"""


def wilson(k: int, n: int, z: float = 1.959964) -> tuple[float | None, float | None, float | None]:
    """Share k/n with its 95% Wilson interval."""
    if not n:
        return None, None, None
    p, z2 = k / n, z * z
    mid, half = p + z2 / (2 * n), z * ((p * (1 - p) + z2 / (4 * n)) / n) ** 0.5
    return p, max(0.0, (mid - half) / (1 + z2 / n)), min(1.0, (mid + half) / (1 + z2 / n))


def _digits_differ(a: list[str], b: list[str]) -> np.ndarray:
    from anyascii import anyascii

    def key(t: str) -> tuple[str, ...]:
        return tuple(sorted(re.findall(r"\d+", anyascii(t))))

    return np.array([key(x) != key(y) for x, y in zip(a, b, strict=True)], dtype=float)


def _best(q: np.ndarray, p: np.ndarray, size: int) -> tuple[np.ndarray, np.ndarray]:
    """Per query, the row of its best-scored pair (-1 if none) and that score."""
    order = np.lexsort((-p, q))
    first = order[np.unique(q[order], return_index=True)[1]]
    row, score = np.full(size, -1), np.zeros(size)
    row[q[first]], score[q[first]] = first, p[first]
    return row, score


def cutoff(score: np.ndarray, right: np.ndarray, target: float) -> float:
    """The lowest score with cumulative precision at or above `target`, never below 0.5."""
    order = np.argsort(-score, kind="stable")
    precision = np.cumsum(right[order]) / np.arange(1, len(order) + 1)
    good = np.flatnonzero(precision >= target)
    return max(0.5, float(score[order][good[-1]])) if len(good) else 1.01


def _fit(x: np.ndarray, y: np.ndarray) -> Callable[[np.ndarray], np.ndarray]:
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import PolynomialFeatures, StandardScaler

    m = make_pipeline(StandardScaler(), PolynomialFeatures(2, include_bias=False),
                      LogisticRegression(max_iter=2000)).fit(x, y)  # fmt: skip
    return lambda v: m.predict_proba(v)[:, 1]


def decide(out: Path = OUT, gold: Path | None = None) -> dict[str, Any]:
    gold = gold or out / "gold"
    gold.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET enable_progress_bar = false")
    con.execute(f"SET temp_directory = '{(out / 'tmp').as_posix()}'")
    for name in ("queries", "pool", "linked", "truth", "lag_base", "item_first"):
        con.execute(f"CREATE VIEW {name} AS FROM read_parquet('{(out / name).as_posix()}.parquet')")
    con.execute("CREATE VIEW candidates AS FROM "
                f"read_parquet('{(out / 'candidates_*.parquet').as_posix()}')")  # fmt: skip
    pairs = con.sql(PAIRS_SQL).to_arrow_table()
    queries = con.sql("SELECT q, wiki, page_title, created_at, kind, item_id, removed "
                          "FROM queries ORDER BY q").to_arrow_table()  # fmt: skip
    size = queries.num_rows
    wiki = np.array(queries["wiki"].to_pylist())
    hidden = np.array(queries["kind"].to_pylist()) == "hidden"
    sql = "SELECT q FROM queries JOIN pool USING (item_id) WHERE NOT removed"
    in_pool = {r[0] for r in con.execute(sql).fetchall()}
    own = np.array([i if q in in_pool else -1
                    for q, i in enumerate(queries["item_id"].to_pylist())])  # fmt: skip

    pq_, item = pairs["q"].to_numpy(), pairs["item_id"].to_numpy()
    digits = _digits_differ(pairs["page_title"].to_pylist(), pairs["title"].to_pylist())
    x = np.stack([digits if f == "digits_differ" else pairs[f].to_numpy().astype(float)
                  for f in FEATURES], axis=1)  # fmt: skip
    label = item == own[pq_]
    tuning = hidden & ~np.isin(wiki, HELD_OUT)
    fold = np.random.default_rng(20261228).integers(0, 5, size)

    def score_all(columns: list[int]) -> tuple[np.ndarray, np.ndarray, float]:
        """Best candidate and score per query; tuning queries are scored out of fold."""
        v, train = x[:, columns], tuning[pq_]
        p = _fit(v[train], label[train])(v)
        for k in range(5):
            inside = train & (fold[pq_] == k)
            p[inside] = _fit(v[train & ~inside], label[train & ~inside])(v[inside])
        row, best = _best(pq_, p, size)
        ok = np.where(row >= 0, label[row], False)
        return row, best, cutoff(best[tuning], ok[tuning], CV_PRECISION)

    row, score, cut = score_all(list(range(len(FEATURES))))
    title_only = [FEATURES.index(f) for f in ("lex", "lex_margin", "digits_differ",
                                              "english_older")]  # fmt: skip
    row_t, score_t, cut_t = score_all(title_only)

    answers: dict[str, dict[int, int | None]] = {"cx": {}, "later": {}}
    for q, source, answer in con.execute(ANSWERS_SQL).fetchall():
        answers[source][q] = answer
    real: dict[int, set[int]] = {}
    for found in answers.values():
        for q, answer in found.items():
            real.setdefault(q, set()).update([] if answer is None else [answer])

    def measure(name: str, kind: str, qs: np.ndarray, truth: Callable[[int], set[int]],
                rows: np.ndarray, scores: np.ndarray, threshold: float,
                ) -> dict[str, Any]:  # fmt: skip
        """Published = scored at or above the cut-off. Recall counts queries that have an answer."""
        published = correct = answerable = found = 0
        for q in qs:
            want = truth(int(q))
            answerable += bool(want)
            if rows[q] >= 0 and scores[q] >= threshold:
                published += 1
                hit = int(item[rows[q]]) in want
                correct += hit
                found += hit
        p, lo, hi = wilson(correct, published)
        r, rlo, rhi = wilson(found, answerable)
        return {"test": kind, "slice": name, "queries": len(qs), "published": published,
                "correct": correct, "precision": p, "precision_low": lo, "precision_high": hi,
                "answerable": answerable, "recall": r, "recall_low": rlo,
                "recall_high": rhi}  # fmt: skip

    groups = {"all": np.ones(size, bool), "held_out": np.isin(wiki, HELD_OUT)}
    groups |= {f"tier:{t}": np.isin(wiki, w) for t, w in TIERS.items()}
    groups |= {f"family:{f}": np.isin(wiki, w) for f, w in FAMILIES.items()}
    groups |= {w: wiki == w for w in sorted(set(wiki))}
    judged = np.zeros(size, bool)
    judged[list(real)] = True
    tests = {
        "hidden": (hidden, lambda q: {int(own[q])} - {-1}, row, score, cut),
        "hidden_title_only": (hidden, lambda q: {int(own[q])} - {-1}, row_t, score_t, cut_t),
        "real": (judged, lambda q: real[q], row, score, cut),
        "real_title_only": (judged, lambda q: real[q], row_t, score_t, cut_t),
    }
    for source, found in answers.items():
        mask = np.zeros(size, bool)
        mask[list(found)] = True
        truth = lambda q, f=found: set() if f[q] is None else {f[q]}  # noqa: E731
        tests[f"real_{source}"] = (mask, truth, row, score, cut)
    evaluation = [measure(name, kind, np.flatnonzero(base & mask), truth, r, s, c)
                  for kind, (base, truth, r, s, c) in tests.items()
                  for name, mask in groups.items()]  # fmt: skip
    by = {(e["test"], e["slice"]): e for e in evaluation}

    def status(w: str) -> str:
        r, h = by["real", w], by["hidden", w]
        if (h["precision"] or 0) < PASS or (r["published"] >= PASS_N and (
                r["precision"] < PASS or r["precision_low"] < PASS_LOW)):  # fmt: skip
            return "not reliable"
        return "reliable" if r["published"] >= PASS_N else "not enough evidence"

    wikis = sorted(set(wiki))
    state = {w: status(w) for w in wikis}
    chosen = (row >= 0) & (score >= cut) & ~hidden
    now_linked = np.zeros(size, bool)
    now_linked[list(answers["later"])] = True
    qs = np.flatnonzero(chosen & ~now_linked)
    # an item can take one article per language: the best-scored claim stays
    claims: dict[tuple[str, int], int] = {}
    for q in sorted(qs, key=lambda q: (-score[q], q)):
        claims.setdefault((wiki[q], int(item[row[q]])), q)
    qs = np.array(sorted(claims.values()), dtype=int)
    accepted = pa.table({
        "wiki": wiki[qs], "page_title": queries["page_title"].take(qs),
        "created_at": queries["created_at"].take(qs), "item_id": item[row[qs]],
        "en_title": pairs["title"].take(row[qs]), "score": np.round(score[qs], 4),
        "cosine": np.round(x[row[qs], 0], 4), "title_similarity": np.round(x[row[qs], 1], 4),
        "english_older": x[row[qs], FEATURES.index("english_older")].astype(bool),
    })  # fmt: skip
    con.register("accepted", accepted)
    lag = {w: (a, b) for w, a, b in con.execute(LAG_SQL).fetchall()}
    spec = encoder_spec()
    model = f"{spec['repo']}@{spec['revision'][:8]}"
    languages = []
    for w in wikis:
        r, h = by["real", w], by["hidden", w]
        good = state[w] == "reliable"
        before, after = lag.get(w, (None, None))
        languages.append({
            "wiki": w, "status": state[w], "held_out": w in HELD_OUT,
            "size_tier": next(t for t, ws in TIERS.items() if w in ws),
            "unlinked_articles": int(((wiki == w) & ~hidden).sum()),
            "proposed": int((wiki[qs] == w).sum()),
            "judged": r["published"], "judged_correct": r["correct"],
            "precision": r["precision"], "precision_low": r["precision_low"],
            "precision_high": r["precision_high"], "recall": r["recall"],
            "recall_answers": r["answerable"], "hidden_precision": h["precision"],
            "hidden_recall": h["recall"],
            "median_lag_days": None if before is None else round(before, 1),
            "median_lag_days_if_linked": round(after, 1) if good and after is not None else None,
            "snapshot": SNAPSHOT, "model": model,
        })  # fmt: skip
    text, whole, real_, flag = pa.string(), pa.int64(), pa.float64(), pa.bool_()
    kinds = {"wiki": text, "status": text, "held_out": flag, "size_tier": text, "snapshot": text,
             "model": text, "precision": real_, "precision_low": real_, "precision_high": real_,
             "recall": real_, "hidden_precision": real_, "hidden_recall": real_,
             "median_lag_days": real_, "median_lag_days_if_linked": real_}  # fmt: skip
    schema = pa.schema([(k, kinds.get(k, whole)) for k in languages[0]])
    pq.write_table(pa.Table.from_pylist(languages, schema), gold / "gold_link_languages.parquet")
    keep = np.isin(wiki[qs], [w for w in wikis if state[w] == "reliable"])
    pq.write_table(accepted.filter(pa.array(keep)).sort_by(
        [("wiki", "ascending"), ("score", "descending"), ("page_title", "ascending")]),
        gold / "gold_link_candidates.parquet")  # fmt: skip
    schema = pa.schema([(k, text if k in ("test", "slice") else
                         real_ if k.startswith(("precision", "recall")) else whole)
                        for k in evaluation[0]])  # fmt: skip
    pq.write_table(pa.Table.from_pylist(evaluation, schema), gold / "gold_link_eval.parquet")
    pq.write_table(accepted, out / "proposals_all.parquet")
    summary = {"cutoff": cut, "cutoff_title_only": cut_t, "pairs": pairs.num_rows, "queries": size,
               "hidden": int(hidden.sum()), "judged": int(judged.sum()), "proposed": len(qs),
               "listed": int(keep.sum()), "status": state}  # fmt: skip
    bins = np.clip((score[hidden] * 10).astype(int), 0, 9)
    ok = np.where(row >= 0, label[row], False)[hidden]
    summary["calibration"] = [
        {"score_from": b / 10, "n": int((bins == b).sum()),
         "mean_score": round(float(score[hidden][bins == b].mean()), 3),
         "share_right": round(float(ok[bins == b].mean()), 3)}
        for b in range(10) if (bins == b).any()
    ]  # fmt: skip
    (out / "summary.json").write_text(json.dumps(summary, indent=1), "utf-8")
    return summary
