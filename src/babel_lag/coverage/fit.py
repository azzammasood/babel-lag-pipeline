"""The hazard model, its backtest and the published tables (docs/ai-design.md, feature 2).

Everything a prediction uses is dated at or before its cutoff: `snapshot` is the only reader of
the history and takes the cutoff as its limit; a test replays it on a truncated history.
Writes `gold_coverage_curves`, `gold_coverage_estimates` and `gold_coverage_eval`.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from babel_lag.coverage import HUBS, OUT, REPLAYS, STEP, STEPS, TEST, TUNE, label
from babel_lag.coverage.curves import Cube, chance, hazard, reached
from babel_lag.links.decide import FAMILIES, TIERS
from babel_lag.policy import load_slice

TRAIN_WAITING, SCORE_WAITING = 40_000, 100_000  # uncovered topics drawn per language
BOOT, SEED = 400, 7
RATIO = (0.67, 1.5)  # allowed observed / expected
BANDS = ((1, 1, "1"), (2, 4, "2-4"), (5, 9, "5-9"), (10, 29, "10-29"), (30, 999, "30+"))
CANDIDATES = ("logistic", "trees_31", "trees_63")
CURVE_MONTHS = tuple(range(6, 61, 6))


class History:
    def __init__(self, src: Path) -> None:
        self.langs = sorted(f"{c}wiki" for c in load_slice()["languages"])
        self.flags = list(dict.fromkeys((*HUBS, *self.langs)))
        self.con = con = duckdb.connect()
        con.execute("SET preserve_insertion_order = false")
        for t in ("coverage", "items"):
            con.execute(f"CREATE VIEW {t} AS SELECT * FROM '{(src / f'{t}.parquet').as_posix()}'")
        con.execute("CREATE TABLE langs (wiki VARCHAR, lang INTEGER)")
        con.executemany(
            "INSERT INTO langs VALUES (?, ?)", [[w, i] for i, w in enumerate(self.langs)]
        )
        last = con.execute(f"SELECT max(last_created_at) AT TIME ZONE 'UTC' FROM "
                           f"'{(src / 'meta.parquet').as_posix()}'").fetchall()[0][0]  # fmt: skip
        # a month that had barely begun when the dump was cut is not used
        self.end = (last.year - 2001) * 12 + last.month - 1 - (last.day < 28)
        self.cube = Cube(con, self.langs, self.end)

    def snapshot(self, cutoff: int, known: int, waiting: int, salt: int) -> dict[str, np.ndarray]:
        """Waiting (topic, language) pairs as they stood at the cutoff. Outcomes are read up to
        `known`, at most 24 months on. wait = month covered minus cutoff, or 0 if not by then."""
        con, until = self.con, min(known, cutoff + STEP * STEPS)
        total = con.execute(f"SELECT count(*) FROM items WHERE first_month <= {cutoff}").fetchall()
        have = con.execute(f"SELECT wiki, count(*) FROM coverage JOIN langs USING (wiki) "
                           f"WHERE month <= {cutoff} GROUP BY 1").fetchall()  # fmt: skip
        at_risk = np.full(len(self.langs), total[0][0], float)
        for w, k in have:
            at_risk[self.langs.index(w)] -= k
        q = min(1.0, waiting / at_risk.max())
        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE pairs AS
            WITH later AS (
              SELECT c.item_id, l.lang, c.month FROM coverage c JOIN langs l USING (wiki)
              WHERE c.month <= {until}
            ), drawn AS (
              SELECT item_id, first_month, origin FROM items
              WHERE first_month <= {cutoff}
                AND ((item_id * 2654435761 + {salt} * 40503) % 4294967296) < {q} * 4294967296
            )
            SELECT d.item_id, l.lang, d.first_month, d.origin, 0 AS wait
            FROM drawn d CROSS JOIN langs l
            WHERE NOT EXISTS (SELECT 1 FROM later x WHERE x.item_id = d.item_id AND x.lang = l.lang)
            UNION ALL
            SELECT x.item_id, x.lang, i.first_month, i.origin, x.month - {cutoff}
            FROM later x JOIN items i USING (item_id)
            WHERE x.month > {cutoff} AND i.first_month <= {cutoff}""")
        flags = ", ".join(f"CAST(max(CASE WHEN wiki = '{w}' THEN 1 ELSE 0 END) AS TINYINT) AS {w}"
                          for w in self.flags)  # fmt: skip
        cols = con.execute(f"""
            WITH f AS (
              SELECT item_id, count(*) AS n, count(*) FILTER (month > {cutoff - 3}) AS n3,
                     count(*) FILTER (month > {cutoff - 12}) AS n12, {flags}
              FROM coverage
              WHERE month <= {cutoff} AND item_id IN (SELECT item_id FROM pairs)
              GROUP BY item_id
            )
            SELECT p.item_id, p.lang, {cutoff} - p.first_month AS age, p.wait,
                   CAST(p.origin = 'enwiki' AS TINYINT) AS from_en, f.* EXCLUDE (item_id)
            FROM pairs p JOIN f USING (item_id) ORDER BY p.item_id, p.lang""").fetchnumpy()
        s = {k: np.asarray(v) for k, v in cols.items()}
        # covered pairs are all here (weight 1); waiting ones are weighted back to their number
        met = s["wait"] > 0
        left = at_risk - np.bincount(s["lang"][met], minlength=len(self.langs))
        drawn = np.bincount(s["lang"][~met], minlength=len(self.langs))
        s["weight"] = np.where(met, 1.0, (left / np.maximum(drawn, 1))[s["lang"]])
        s["at_risk"] = at_risk
        s["steps"] = np.array((until - cutoff) // STEP)
        s["km_all"], s["km_recent"] = (self._km(s, cutoff, w) for w in (None, 24))
        pace = np.array([self.cube.pace(i, cutoff) for i in range(len(self.langs))])
        s["x"] = np.column_stack([
            s["lang"], np.log1p(s["age"]), np.log(s["n"]), np.log1p(s["n3"]), np.log1p(s["n12"]),
            s["from_en"], np.log(s["km_all"][:, 0] + 1e-7), np.log(s["km_recent"][:, 0] + 1e-7),
            np.log(pace + 1e-8)[s["lang"]], *(s[w] for w in self.flags),
        ]).astype(np.float32)  # fmt: skip
        return s

    def _km(self, s: dict[str, np.ndarray], cutoff: int, window: int | None) -> np.ndarray:
        out = np.zeros((len(s["age"]), STEPS))
        for i in range(len(self.langs)):
            at, h = s["lang"] == i, hazard(*self.cube.table(i, cutoff, window))
            for k in range(STEPS):
                out[at, k] = chance(h, s["age"][at], STEP * (k + 1))
        return out


def _estimator(name: str) -> Any:
    from sklearn.compose import make_column_transformer
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler

    if name == "logistic":
        enc = make_column_transformer((OneHotEncoder(), [0, 1]), remainder=StandardScaler())
        return make_pipeline(enc, LogisticRegression(max_iter=500))
    return HistGradientBoostingClassifier(
        learning_rate=0.1, max_iter=200, max_leaf_nodes=int(name.split("_")[1]),
        min_samples_leaf=200, l2_regularization=1.0, early_stopping=False,
        categorical_features=[0], random_state=SEED)  # fmt: skip


def _steps(x: np.ndarray, k: int) -> np.ndarray:
    """Features for half-year k: language, step, then the rest."""
    return np.column_stack([x[:, 0], np.full(len(x), k, np.float32), x[:, 1:]])


def train(hist: History, name: str, cutoff: int) -> Any:
    """The recipe: topics as they stood 24 and 12 months before, outcomes up to the cutoff."""
    xs, ys, ws = [], [], []
    for back in (24, 12):
        s = hist.snapshot(cutoff - back, cutoff, TRAIN_WAITING, salt=back)
        per_lang = np.bincount(s["lang"], s["weight"], minlength=len(hist.langs))
        w = s["weight"] / per_lang[s["lang"]]  # languages count equally
        for k in range(int(s["steps"])):
            still = (s["wait"] == 0) | (s["wait"] > STEP * k)
            xs.append(_steps(s["x"][still], k))
            ys.append((s["wait"][still] > 0) & (s["wait"][still] <= STEP * (k + 1)))
            ws.append(w[still])
    x, y, w = np.concatenate(xs), np.concatenate(ys), np.concatenate(ws)
    est = _estimator(name)
    fit_args = {"sample_weight": w / w.mean()}
    if name == "logistic":
        fit_args = {"logisticregression__sample_weight": w / w.mean()}
    return est.fit(x, y, **fit_args)


def predict(est: Any, x: np.ndarray) -> np.ndarray:
    alive, out = np.ones(len(x)), np.zeros((len(x), STEPS))
    for k in range(STEPS):
        alive = alive * (1 - est.predict_proba(_steps(x, k))[:, 1])
        out[:, k] = 1 - alive
    return out


def outcome(s: dict[str, np.ndarray]) -> np.ndarray:
    ends = STEP * np.arange(1, int(s["steps"]) + 1)
    return (s["wait"][:, None] > 0) & (s["wait"][:, None] <= ends)


def loss(s: dict[str, np.ndarray], p: np.ndarray) -> np.ndarray:
    y = outcome(s)
    return ((p[:, : y.shape[1]] - y) ** 2).mean(axis=1)


def shares(s: dict[str, np.ndarray], pick: np.ndarray, n: int) -> np.ndarray:
    """Row weights in a slice: languages equal, rows by what they stand for; sums to 1."""
    w = np.where(pick, s["weight"], 0.0)
    per = np.bincount(s["lang"], w, minlength=n)
    return w / np.maximum(per, 1e-300)[s["lang"]] / (per > 0).sum()


def gain(s: dict[str, np.ndarray], diff: np.ndarray, w: np.ndarray) -> tuple[float, float, float]:
    """Mean loss difference with a 95% interval; whole items are resampled."""
    _, item = np.unique(s["item_id"], return_inverse=True)
    per_item = np.bincount(item, diff * w)
    per_item = per_item[per_item != 0]
    rng = np.random.default_rng(SEED)
    boot = [float(per_item @ rng.poisson(1.0, len(per_item))) for _ in range(BOOT)]
    return float(per_item.sum()), *(float(v) for v in np.percentile(boot, [2.5, 97.5]))


def concordance(y: np.ndarray, p: np.ndarray, w: np.ndarray) -> float | None:
    """Chance that a topic covered in time was ranked above one that was not (ties half)."""
    _, g = np.unique(p, return_inverse=True)
    pos, neg = np.bincount(g, w * y), np.bincount(g, w * ~y)
    if pos.sum() == 0 or neg.sum() == 0:
        return None
    return float(pos @ (np.cumsum(neg) - neg / 2) / pos.sum() / neg.sum())


def ratios(s: dict[str, np.ndarray], p: np.ndarray, n: int) -> np.ndarray:
    """Observed / expected coverage per language at 12 and 24 months (NaN if not known yet)."""
    y, out = outcome(s), np.full((n, 2), np.nan)
    for j, k in enumerate((1, 3)):
        if k < y.shape[1]:
            seen = np.bincount(s["lang"], s["weight"] * y[:, k], minlength=n)
            out[:, j] = seen / np.bincount(s["lang"], s["weight"] * p[:, k], minlength=n)
    return out


def _slices(langs: list[str]) -> dict[str, list[str]]:
    return {"all": langs, **{f"tier:{k}": list(v) for k, v in TIERS.items()},
            **{f"family:{k}": list(v) for k, v in FAMILIES.items()},
            **{w: [w] for w in langs}}  # fmt: skip


def evaluate(hist: History, s: dict[str, np.ndarray], preds: dict[str, np.ndarray]) -> list[dict]:
    n, y, rows = len(hist.langs), outcome(s), []
    losses = {m: loss(s, p) for m, p in preds.items()}
    for name, wikis in _slices(hist.langs).items():
        pick = np.isin(s["lang"], [hist.langs.index(w) for w in wikis])
        w = shares(s, pick, n)
        for m, p in preds.items():
            row: dict[str, Any] = {
                "slice": name, "method": m, "topics_waiting": int(round(s["weight"][pick].sum())),
                "covered_24m": int((s["wait"][pick] > 0).sum()), "brier": float(losses[m] @ w),
                "brier_gain": None, "brier_gain_low": None, "brier_gain_high": None}  # fmt: skip
            if m != "model":  # how much lower the model's error is than this baseline's
                d, lo, hi = gain(s, losses[m] - losses["model"], w)
                row |= {"brier_gain": d, "brier_gain_low": lo, "brier_gain_high": hi}
            for k, h in ((1, 12), (3, 24)):
                row[f"observed_{h}m"] = float(w @ y[:, k])
                row[f"expected_{h}m"] = float(w @ p[:, k])
                row[f"concordance_{h}m"] = concordance(y[pick, k], p[pick, k], w[pick])
            rows.append(row)
    return rows


def deciles(s: dict[str, np.ndarray], p: np.ndarray, n: int) -> list[dict[str, float]]:
    w, y = shares(s, np.ones(len(p), bool), n), outcome(s)[:, 1]
    order = np.argsort(p[:, 1], kind="stable")
    bucket = np.minimum((np.cumsum(w[order]) * 10).astype(int), 9)
    out = []
    for b in range(10):
        r = order[bucket == b]
        if len(r):
            out.append({"decile": b + 1, "expected": float(w[r] @ p[r, 1] / w[r].sum()),
                        "observed": float(w[r] @ y[r] / w[r].sum())})  # fmt: skip
    return out


def importance(hist: History, est: Any, s: dict[str, np.ndarray]) -> dict[str, float]:
    """Rise in error at the tuning cutoff when a group of features is shuffled (model card)."""
    groups = {"language": [0, 8], "topic age": [1], "languages that have it": [2],
              "recent gains": [3, 4], "began in English": [5], "Kaplan-Meier rates": [6, 7],
              "which Wikipedias have it": list(range(9, 9 + len(hist.flags)))}  # fmt: skip
    rng = np.random.default_rng(SEED)
    w = shares(s, np.ones(len(s["lang"]), bool), len(hist.langs))
    base, out = float(loss(s, predict(est, s["x"])) @ w), {}
    for name, cols in groups.items():
        x, perm = s["x"].copy(), rng.permutation(len(s["x"]))
        x[:, cols] = x[perm][:, cols]
        out[name] = float(loss(s, predict(est, x)) @ w) / base - 1
    return out


def fit(src: Path = OUT, gold: Path = OUT / "gold") -> dict[str, Any]:
    t0, hist = time.time(), History(src)
    langs, n = hist.langs, len(hist.langs)
    summary: dict[str, Any] = {"snapshot": label(hist.end), "seconds": {}}

    # 1. choose, on outcomes that end where the test begins
    tune = hist.snapshot(TUNE, TEST, SCORE_WAITING, salt=1)
    every = shares(tune, np.ones(len(tune["lang"]), bool), n)
    fitted, summary["tuning_brier"] = {}, {}
    for name in CANDIDATES:
        t = time.time()
        fitted[name] = train(hist, name, TUNE)
        summary["tuning_brier"][name] = float(loss(tune, predict(fitted[name], tune["x"])) @ every)
        summary["seconds"][name] = round(time.time() - t, 1)
    for km in ("km_all", "km_recent"):
        summary["tuning_brier"][km] = float(loss(tune, tune[km]) @ every)
    chosen = min(CANDIDATES, key=lambda m: summary["tuning_brier"][m])
    summary["chosen"] = chosen
    summary["importance"] = importance(hist, fitted[chosen], tune)
    del fitted, tune

    # 2. replay the recipe; 2023-10 is the test
    past: dict[int, np.ndarray] = {}
    for cutoff in (c for c in REPLAYS if c + 12 <= hist.end):
        est = train(hist, chosen, cutoff)
        s = hist.snapshot(cutoff, hist.end, SCORE_WAITING, salt=1)
        p = predict(est, s["x"])
        past[cutoff] = ratios(s, p, n)
        if cutoff == TEST:
            rows = evaluate(
                hist, s, {"model": p, "km_all": s["km_all"], "km_recent": s["km_recent"]}
            )
            summary["deciles"] = deciles(s, p, n)
    summary["observed_over_expected"] = {
        label(c): {w: [None if np.isnan(v) else round(float(v), 3) for v in r[i]]
                   for i, w in enumerate(langs)} for c, r in past.items()}  # fmt: skip

    # 3. the pass marks
    beats = {
        (r["slice"], r["method"]): r["brier_gain_low"] > 0 for r in rows if r["method"] != "model"
    }
    wins = {k: beats[k, "km_all"] and beats[k, "km_recent"] for k in ("all", *langs)}
    flat = all(abs(d["expected"] - d["observed"]) <= 0.05 for d in summary["deciles"])
    ships = wins["all"] and flat
    ok_ratio = {w: bool(np.all((past[TEST][i] >= RATIO[0]) & (past[TEST][i] <= RATIO[1])))
                for i, w in enumerate(langs)}  # fmt: skip
    status = {w: "reliable" if ships and wins[w] and ok_ratio[w] else "not reliable" for w in langs}
    summary |= {"ships": ships, "beats_baselines": wins, "ratio_ok": ok_ratio, "status": status}

    # 4. estimates from the newest month, and the curves
    estimates = _estimates(hist, train(hist, chosen, hist.end), past, status)
    curves = [
        {"wiki": w, "basis": basis, "months": m, "reached": v, "reached_low": lo,
         "reached_high": hi, "snapshot": label(hist.end)}
        for i, w in enumerate(langs)
        for basis, window in (("all history", None), ("last 24 months", 24))
        for d, r in [hist.cube.table(i, hist.end, window)]
        for m in CURVE_MONTHS for v, lo, hi in [reached(d, r, m)]]  # fmt: skip
    gold.mkdir(parents=True, exist_ok=True)
    for r in rows:
        r["status"] = status.get(r["slice"])
        r["test_cutoff"] = label(TEST)
    for name, table in (("curves", curves), ("estimates", estimates), ("eval", rows)):
        pq.write_table(pa.Table.from_pylist(table), gold / f"gold_coverage_{name}.parquet")
    summary["model"] = f"{chosen} (scikit-learn), {STEPS} half-year steps"
    summary["seconds"]["total"] = round(time.time() - t0, 1)
    (src / "summary.json").write_text(json.dumps(summary, indent=1) + "\n", "utf-8", newline="\n")
    return summary


def _estimates(hist: History, est: Any, past: dict, status: dict) -> list[dict[str, Any]]:
    s = hist.snapshot(hist.end, hist.end, SCORE_WAITING, salt=1)
    p, seen = predict(est, s["x"]), np.stack(list(past.values()))
    counts = hist.con.execute(f"""
        WITH n AS (SELECT item_id, count(*) AS n FROM coverage WHERE month <= {hist.end} GROUP BY 1)
        SELECT n, count(*) FROM n GROUP BY 1""").fetchall()
    have = hist.con.execute(f"""
        WITH n AS (SELECT item_id, count(*) AS n FROM coverage WHERE month <= {hist.end} GROUP BY 1)
        SELECT wiki, n, count(*) FROM coverage JOIN langs USING (wiki) JOIN n USING (item_id)
        WHERE month <= {hist.end} GROUP BY 1, 2""").fetchall()
    out = []
    for i, w in enumerate(hist.langs):
        for lo, hi, band in BANDS:
            waiting = sum(k for v, k in counts if lo <= v <= hi)
            waiting -= sum(k for x, v, k in have if x == w and lo <= v <= hi)
            at = (s["lang"] == i) & (s["n"] >= lo) & (s["n"] <= hi)
            row: dict[str, Any] = {"wiki": w, "languages_band": band, "topics_waiting": waiting,
                                   "status": status[w], "snapshot": label(hist.end)}  # fmt: skip
            for j, (k, h) in enumerate(((1, 12), (3, 24))):
                show = status[w] == "reliable" and at.sum() >= 50
                v = float(p[at, k].mean()) if show else None
                row[f"chance_{h}m"] = v
                low, high = np.nanmin(seen[:, i, j]), np.nanmax(seen[:, i, j])
                row[f"chance_{h}m_low"] = None if v is None else min(1.0, v * float(low))
                row[f"chance_{h}m_high"] = None if v is None else min(1.0, v * float(high))
            out.append(row)
    return out
