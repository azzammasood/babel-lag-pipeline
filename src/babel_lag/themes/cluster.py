"""Themes from the encoded descriptions, the test that they are stable, and the gap map
(`gold_theme_gaps`, `gold_themes`). Names are words counted in the descriptions, never generated."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from babel_lag.links.retrieve import Encoder, model, vectors
from babel_lag.themes import OUT, SHARDS

KS, SEEDS = (12, 16, 24, 32, 48), (1, 2, 3, 4, 5)
DIMS, FIT, SAMPLE = 64, 300_000, 200_000
PASS_ARI, PASS_JACCARD, WORD_SHARE, MIN_FOLLOWED = 0.6, 0.5, 0.05, 30


def encode(k: int, encoder: Encoder, out: Path = OUT) -> dict[str, Any]:
    t0 = time.perf_counter()
    rows = duckdb.execute("SELECT text_id, text FROM read_parquet(?) WHERE shard = ? "
                          "ORDER BY text_id",
                          [(out / "texts.parquet").as_posix(), k]).fetchall()  # fmt: skip
    v = vectors([r[1] for r in rows], encoder)
    pq.write_table(pa.table({"text_id": [r[0] for r in rows],
                             "vector": pa.array([x.tobytes() for x in v], pa.binary(v.shape[1]))}),
                   out / f"vectors_{k:02d}.parquet", compression="none")  # fmt: skip
    info = {"shard": k, "texts": len(rows), "seconds": round(time.perf_counter() - t0, 1)}
    (out / f"info_{k:02d}.json").write_text(json.dumps(info), "utf-8")
    return info


def _reduce(out: Path, n: int, weight: np.ndarray, rng: np.random.Generator) -> np.ndarray:
    """Unit vectors on their first principal components, shard by shard (bounded memory)."""
    from sklearn.decomposition import PCA

    def load(k: int) -> tuple[np.ndarray, np.ndarray]:
        t = pq.read_table(out / f"vectors_{k:02d}.parquet")
        raw = b"".join(t["vector"].to_pylist())
        f = np.frombuffer(raw, np.int8).reshape(t.num_rows, -1).astype(np.float32)
        return t["text_id"].to_numpy(), f / np.maximum(np.linalg.norm(f, axis=1, keepdims=True), 1)

    picks = []
    for k in range(SHARDS):
        ids, f = load(k)
        if len(ids):
            p = weight[ids] / weight[ids].sum()
            picks.append(f[rng.choice(len(ids), min(FIT // SHARDS, 4 * len(ids)), p=p)])
    fitted = np.concatenate(picks)
    pca = PCA(min(DIMS, *fitted.shape), random_state=0).fit(fitted)
    x = np.zeros((n, pca.n_components_), np.float32)
    for k in range(SHARDS):
        ids, f = load(k)
        if len(ids):
            x[ids] = pca.transform(f)
    return x


def _overlap(a: np.ndarray, b: np.ndarray, k: int) -> np.ndarray:
    """For each theme of a, the Jaccard overlap with its best match in b."""
    both = np.bincount(a * k + b, minlength=k * k).reshape(k, k).astype(float)
    union = both.sum(1, keepdims=True) + both.sum(0, keepdims=True) - both
    return (both / np.maximum(union, 1)).max(axis=1)


def names(texts: list[str], topics: np.ndarray, theme: np.ndarray, k: int) -> list[str]:
    """Three distinctive words per theme, each in at least 5% of its own descriptions."""
    from sklearn.feature_extraction.text import CountVectorizer

    cv = CountVectorizer(binary=True, stop_words="english", token_pattern=r"(?u)\b[^\W\d_]{3,}\b",
                         max_features=20_000, dtype=np.float32)  # fmt: skip
    words_in = cv.fit_transform(texts)
    vocab = cv.get_feature_names_out()
    every = np.asarray(words_in.T @ topics).ravel() / topics.sum()
    out: list[str] = []
    for c in range(k):
        mine = theme == c
        share = np.asarray(words_in[mine].T @ topics[mine]).ravel() / max(topics[mine].sum(), 1)
        score = np.where(share >= WORD_SHARE, share * np.log(np.maximum(share, 1e-9) / every), 0.0)
        ranked = [str(vocab[i]) for i in np.argsort(-score, kind="stable")[:8] if score[i] > 0]
        name = next((n for m in range(3, 9) if (n := ", ".join(ranked[:m])) not in out), "")
        out.append(name or f"theme {c + 1}")
    return out


def cluster(out: Path = OUT, gold: Path | None = None) -> dict[str, Any]:
    from sklearn.cluster import KMeans
    from sklearn.metrics import adjusted_rand_score

    t0, rng = time.perf_counter(), np.random.default_rng(0)
    con = duckdb.connect()
    for t in ("topics", "texts", "cells", "totals"):
        con.execute(f"CREATE VIEW {t} AS SELECT * FROM '{(out / f'{t}.parquet').as_posix()}'")
    rows = con.execute("SELECT text, topics FROM texts ORDER BY text_id").fetchall()
    texts, topics = [r[0] for r in rows], np.array([r[1] for r in rows], float)
    x = _reduce(out, len(texts), topics, rng)
    p = topics / topics.sum()
    fit_on, sample = rng.choice(len(p), FIT, p=p), rng.choice(len(p), SAMPLE, p=p)

    agreement, runs = {}, {}
    for k in (k for k in KS if k < len(texts)):
        runs[k] = [KMeans(k, n_init=3, random_state=s).fit(x[fit_on]).predict(x) for s in SEEDS]
        ari = np.eye(len(SEEDS))
        for i in range(len(SEEDS)):
            for j in range(i):
                ari[i, j] = ari[j, i] = adjusted_rand_score(runs[k][i][sample], runs[k][j][sample])
        agreement[k] = ari
    mean_ari = {k: float((a.sum() - len(a)) / (a.size - len(a))) for k, a in agreement.items()}
    passed = [k for k, v in mean_ari.items() if v >= PASS_ARI]
    totals = con.sql("SELECT * FROM totals").to_arrow_table().to_pylist()[0]
    summary: dict[str, Any] = {
        **{k: str(v) if k.startswith("views") else v for k, v in totals.items()},
        "texts": len(texts),
        "mean_ari": {str(k): round(v, 4) for k, v in mean_ari.items()},
        "ships": bool(passed),
        "encoder": f"{model()['repo']}@{model()['revision'][:8]}",
    }
    if passed:
        k = max(passed)
        best = int(agreement[k].sum(axis=1).argmax())
        theme = runs[k][best].astype(int)
        seen = np.mean([_overlap(theme[sample], r[sample].astype(int), k)
                        for i, r in enumerate(runs[k]) if i != best], axis=0)  # fmt: skip
        summary |= {"k": k, "seed": SEEDS[best]}
        summary |= _gold(con, x, texts, topics, theme, seen, k, gold or out / "gold")
    summary["seconds"] = round(time.perf_counter() - t0, 1)
    (out / "summary.json").write_text(json.dumps(summary, indent=1) + "\n", "utf-8", newline="\n")
    return summary


def _gold(con: Any, x: np.ndarray, texts: list[str], topics: np.ndarray, theme: np.ndarray,
          seen: np.ndarray, k: int, gold: Path) -> dict[str, Any]:  # fmt: skip
    label = names(texts, topics, theme, k)
    centre = np.stack([np.average(x[theme == c], axis=0, weights=topics[theme == c])
                       for c in range(k)])  # fmt: skip
    far = np.linalg.norm(x - centre[theme], axis=1)
    con.register("of_text", pa.table({"text_id": np.arange(len(texts)), "theme_id": theme + 1,
                                      "far": far}))  # fmt: skip
    con.register("info", pa.table({"theme_id": np.arange(1, k + 1), "theme": label,
                                   "stability": seen, "stable": seen >= PASS_JACCARD}))  # fmt: skip
    con.execute("CREATE TABLE placed AS SELECT t.*, o.theme_id, o.far FROM topics t "
                "JOIN of_text o USING (text_id)")  # fmt: skip
    gold.mkdir(parents=True, exist_ok=True)
    # examples: of the 200 topics nearest the centre, the three most viewed
    con.execute(f"""
        COPY (
          WITH near AS (
            SELECT *, row_number() OVER (PARTITION BY theme_id ORDER BY far, item_id) AS r
            FROM placed
          ), top AS (
            SELECT theme_id, title,
                   row_number() OVER (PARTITION BY theme_id ORDER BY views DESC, item_id) AS v
            FROM near WHERE r <= 200
          )
          SELECT i.theme_id, i.theme, i.stability, i.stable, n.topics, n.views,
                 e.examples, tot.topics_all, tot.topics_described,
                 CAST(tot.views_from AS VARCHAR) AS views_from,
                 CAST(tot.views_to AS VARCHAR) AS views_to
          FROM info i
          JOIN (SELECT theme_id, count(*) AS topics, CAST(sum(views) AS BIGINT) AS views
                FROM placed GROUP BY 1) n USING (theme_id)
          JOIN (SELECT theme_id, string_agg(title, '; ' ORDER BY v) AS examples
                FROM top WHERE v <= 3 GROUP BY 1) e USING (theme_id)
          CROSS JOIN totals tot ORDER BY theme_id
        ) TO '{(gold / "gold_themes.parquet").as_posix()}' (FORMAT parquet)""")
    con.execute(f"""
        COPY (
          WITH size AS (
            SELECT theme_id, count(*) AS topics, sum(views) AS views FROM placed GROUP BY 1
          ), here AS (
            SELECT p.theme_id, c.wiki, count(*) AS covered, sum(p.views) AS covered_views,
                   count(*) FILTER (followed) AS followed,
                   median(lag_days) FILTER (followed) AS lag
            FROM cells c JOIN placed p USING (item_id) GROUP BY 1, 2
          ), overall AS (
            SELECT wiki, count(*) * 100.0 / (SELECT count(*) FROM placed) AS pct
            FROM cells GROUP BY 1
          )
          SELECT s.theme_id, i.theme, o.wiki, s.topics, coalesce(h.covered, 0) AS covered,
                 coalesce(h.covered, 0) * 100.0 / s.topics AS coverage_pct,
                 coalesce(h.covered, 0) * 100.0 / s.topics / o.pct AS relative_coverage,
                 CASE WHEN h.followed >= {MIN_FOLLOWED} THEN h.lag END AS median_lag_days,
                 CAST(s.views - coalesce(h.covered_views, 0) AS BIGINT) AS views_without_article,
                 CASE WHEN s.views > 0 THEN
                   (s.views - coalesce(h.covered_views, 0)) * 100.0 / s.views END
                   AS views_without_article_pct
          FROM size s JOIN info i USING (theme_id) CROSS JOIN overall o
          LEFT JOIN here h ON h.theme_id = s.theme_id AND h.wiki = o.wiki
          WHERE i.stable ORDER BY 1, 3
        ) TO '{(gold / "gold_theme_gaps.parquet").as_posix()}' (FORMAT parquet)""")
    return {"themes_stable": int((seen >= PASS_JACCARD).sum()),
            "topics_stable": int(topics[(seen >= PASS_JACCARD)[theme]].sum())}  # fmt: skip
