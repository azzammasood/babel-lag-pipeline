# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = [
#   "anyascii==0.3.3", "duckdb==2.0.1", "numpy==2.5.5", "onnxruntime==1.32.0",
#   "safetensors==0.8.0", "scikit-learn==1.10.0", "tokenizers==0.23.3",
# ]
# ///
"""AI spike, step 2: which encoder finds an article's English counterpart (docs/ai-design.md).

    uv run --script scripts/spike/ai_encoders.py pool <pages_enwiki.parquet>
    uv run --script scripts/spike/ai_encoders.py run <title|labse|e5-small>
    uv run --script scripts/spike/ai_encoders.py score

Dependencies are pinned here, not in the project lock: nothing in production uses them yet.
"""

from __future__ import annotations

import hashlib
import json
import sys
import time
import urllib.request
from pathlib import Path

import duckdb
import numpy as np
from anyascii import anyascii

SAMPLE = Path("tests/fixtures/ai_sample.parquet")
OUT = Path("data/ai_spike")
POOL = OUT / "pool.parquet"
DISTRACTORS = 50_000
TOP = 100
RRF_K = 60
BOOT = 2_000
HELD_OUT = {"elwiki", "tewiki", "yowiki", "sowiki"}
TIERS = {
    "high": ["urwiki", "mswiki", "eowiki", "cywiki", "elwiki"],
    "mid": ["tawiki", "bnwiki", "hiwiki", "swwiki", "tewiki", "hawiki", "mrwiki", "pawiki",
            "igwiki", "tlwiki"],
    "low": ["yowiki", "newiki", "amwiki", "sowiki", "zuwiki"],
}  # fmt: skip
FAMILIES = {
    "Indo-Aryan": ["urwiki", "bnwiki", "hiwiki", "mrwiki", "newiki", "pawiki"],
    "Dravidian": ["tawiki", "tewiki"],
    "Niger-Congo": ["swwiki", "yowiki", "igwiki", "zuwiki"],
    "Afro-Asiatic": ["amwiki", "hawiki", "sowiki"],
    "Austronesian": ["mswiki", "tlwiki"],
    "Other": ["elwiki", "cywiki", "eowiki"],
}
MODELS = json.loads(Path("config/ai_models.json").read_text(encoding="utf-8"))


def peak_mb() -> float:
    status = Path("/proc/self/status")
    if not status.exists():
        return 0.0
    line = next(x for x in status.read_text().splitlines() if x.startswith("VmHWM"))
    return round(int(line.split()[1]) / 1024, 1)


def load() -> tuple[list[tuple[str, str, str, str]], list[str], np.ndarray]:
    con = duckdb.connect()
    queries = con.execute(
        "SELECT wiki, stratum, title, en_title FROM read_parquet(?) ORDER BY wiki, stratum, title",
        [SAMPLE.as_posix()],
    ).fetchall()
    pool = [
        r[0]
        for r in con.execute(
            "SELECT title FROM read_parquet(?) ORDER BY title", [POOL.as_posix()]
        ).fetchall()
    ]
    index = {t: i for i, t in enumerate(pool)}
    return queries, pool, np.array([index[q[3]] for q in queries])


def build_pool(enwiki: str) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(
        f"""COPY (
        SELECT DISTINCT title FROM (
          SELECT en_title AS title FROM read_parquet('{SAMPLE.as_posix()}')
          UNION ALL
          (SELECT replace(page_title, '_', ' ') FROM read_parquet('{enwiki}')
           WHERE NOT is_redirect AND NOT is_deleted
           ORDER BY md5('babel-ai-1' || page_title) LIMIT {DISTRACTORS})
        ) ORDER BY title) TO '{POOL.as_posix()}' (FORMAT parquet)"""
    )
    print(con.execute(f"SELECT count(*) FROM '{POOL.as_posix()}'").fetchone())


def fetch(model: dict) -> dict[str, Path]:
    paths = {}
    for pinned in model["files"]:
        name, want = pinned["path"], pinned["sha256"]
        target = OUT / "models" / model["repo"].replace("/", "__") / name
        target.parent.mkdir(parents=True, exist_ok=True)
        url = f"https://huggingface.co/{model['repo']}/resolve/{model['revision']}/{name}"
        digest = hashlib.sha256()
        with urllib.request.urlopen(url, timeout=120) as r, target.open("wb") as fh:
            while block := r.read(1 << 20):
                digest.update(block)
                fh.write(block)
        if digest.hexdigest() != want:
            raise SystemExit(f"{name}: SHA-256 {digest.hexdigest()} is not the pinned {want}")
        paths[name] = target
    return paths


def encoder(name: str):
    import onnxruntime as ort
    from safetensors.numpy import load_file
    from tokenizers import Tokenizer

    model = MODELS[name]
    paths = fetch(model)
    tok = Tokenizer.from_file(str(next(p for n, p in paths.items() if "tokenizer" in n)))
    pad = "[PAD]" if name == "labse" else "<pad>"
    tok.enable_truncation(64)
    tok.enable_padding(pad_id=tok.token_to_id(pad), pad_token=pad)
    session = ort.InferenceSession(
        str(paths["onnx/model.onnx"]), providers=["CPUExecutionProvider"]
    )
    wanted = {i.name for i in session.get_inputs()}
    dense = load_file(paths["2_Dense/model.safetensors"]) if name == "labse" else None

    def encode(texts: list[str], batch: int = 64) -> np.ndarray:
        order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
        out = None
        for start in range(0, len(order), batch):
            ids = order[start : start + batch]
            enc = tok.encode_batch([model["prefix"] + texts[i] for i in ids])
            feed = {
                "input_ids": np.array([e.ids for e in enc], dtype=np.int64),
                "attention_mask": np.array([e.attention_mask for e in enc], dtype=np.int64),
                "token_type_ids": np.array([e.type_ids for e in enc], dtype=np.int64),
            }
            hidden = session.run(None, {k: v for k, v in feed.items() if k in wanted})[0]
            if dense is not None:  # LaBSE: CLS token, dense layer, tanh
                vec = np.tanh(hidden[:, 0] @ dense["linear.weight"].T + dense["linear.bias"])
            else:  # e5: mean over real tokens
                mask = feed["attention_mask"][..., None]
                vec = (hidden * mask).sum(1) / mask.sum(1)
            vec = vec / np.linalg.norm(vec, axis=1, keepdims=True)
            if out is None:
                out = np.zeros((len(texts), vec.shape[1]), dtype=np.float32)
            out[ids] = vec
        return out

    size = sum(p.stat().st_size for p in paths.values())
    return encode, {"model_bytes": size, "revision": model["revision"], "licence": model["licence"]}


def top(scores: np.ndarray) -> np.ndarray:
    part = np.argpartition(-scores, TOP, axis=1)[:, :TOP]
    order = np.argsort(-np.take_along_axis(scores, part, 1), axis=1, kind="stable")
    return np.take_along_axis(part, order, 1).astype(np.int32)


def run(name: str) -> None:
    queries, pool, _ = load()
    titles = [q[2] for q in queries]
    info: dict = {"method": name, "queries": len(titles), "pool": len(pool)}
    if name == "title":
        from sklearn.feature_extraction.text import TfidfVectorizer

        started = time.perf_counter()
        vec = TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 4), sublinear_tf=True)
        p = vec.fit_transform([anyascii(t).lower() for t in pool])
        q = vec.transform([anyascii(t).lower() for t in titles])
        ranked = [top((q[i : i + 200] @ p.T).toarray()) for i in range(0, len(titles), 200)]
    else:
        encode, extra = encoder(name)
        info |= extra
        encode(titles[:64])  # warm up
        started = time.perf_counter()
        p, q = encode(pool), encode(titles)
        info["titles_per_second"] = round(
            (len(pool) + len(titles)) / (time.perf_counter() - started), 1
        )
        ranked = [top(q[i : i + 500] @ p.T) for i in range(0, len(titles), 500)]
    info["seconds"] = round(time.perf_counter() - started, 1)
    info["peak_rss_mb"] = peak_mb()
    np.save(OUT / f"top_{name}.npy", np.concatenate(ranked))
    (OUT / f"info_{name}.json").write_text(json.dumps(info), encoding="utf-8")
    print(info)


def fuse(a: np.ndarray, b: np.ndarray, size: int) -> np.ndarray:
    out = np.empty_like(a)
    weight = 1.0 / (RRF_K + 1 + np.arange(TOP))
    for i in range(len(a)):
        score = np.zeros(size, dtype=np.float32)
        score[a[i]] += weight
        score[b[i]] += weight
        out[i] = np.argsort(-score, kind="stable")[:TOP]
    return out


def score() -> None:
    queries, pool, truth = load()
    wiki = np.array([q[0] for q in queries])
    recent = np.array([q[1] == "recent" for q in queries])
    hard = np.array([anyascii(q[2]).lower() != anyascii(q[3]).lower() for q in queries])
    tops = {n: np.load(OUT / f"top_{n}.npy") for n in ("title", "labse", "e5-small")}
    for n in MODELS:
        tops[f"{n}+title"] = fuse(tops[n], tops["title"], len(pool))
    hits = {
        n: {k: (t[:, :k] == truth[:, None]).any(1).astype(float) for k in (1, 10)}
        for n, t in tops.items()
    }

    rng = np.random.default_rng(20261227)
    groups = [np.flatnonzero((wiki == w) & hard) for w in sorted(set(wiki))]
    draws = {int(g[0]): rng.integers(0, len(g), (BOOT, len(g))) for g in groups if len(g)}

    def interval(values: np.ndarray, mask: np.ndarray) -> dict:
        """Mean over hard queries in `mask`, and a bootstrap resampled within each language."""
        total, n = np.zeros(BOOT), 0
        for g in groups:
            if not len(g):
                continue
            inside = mask[g]
            if inside.all():
                total += values[g][draws[int(g[0])]].sum(1)
                n += len(g)
            elif inside.any():
                sub = g[inside]
                total += values[sub][rng.integers(0, len(sub), (BOOT, len(sub)))].sum(1)
                n += len(sub)
        if not n:
            return {"n": 0}
        lo, hi = np.percentile(total / n, [2.5, 97.5])
        mean = float(values[mask & hard].mean())
        return {
            "n": n,
            "value": round(mean, 4),
            "lo": round(float(lo), 4),
            "hi": round(float(hi), 4),
        }

    every = np.ones(len(wiki), dtype=bool)
    slices = {"all": every, "recent": recent, "held_out": np.isin(wiki, sorted(HELD_OUT))}
    slices |= {f"tier:{t}": np.isin(wiki, w) for t, w in TIERS.items()}
    slices |= {f"family:{f}": np.isin(wiki, w) for f, w in FAMILIES.items()}
    slices |= {f"wiki:{w}": wiki == w for w in sorted(set(wiki))}
    result = {
        "queries": len(queries), "hard": int(hard.sum()), "pool": len(pool),
        "sample_sha256": hashlib.sha256(SAMPLE.read_bytes()).hexdigest(),
        "runs": [json.loads((OUT / f"info_{n}.json").read_text()) for n in ("title", *MODELS)],
        "recall": {
            s: {n: {f"at_{k}": interval(h[k], m) for k in h} for n, h in hits.items()}
            for s, m in slices.items()
        },
        "recall10_minus_title": {
            s: {n: interval(h[10] - hits["title"][10], m) for n, h in hits.items() if n != "title"}
            for s, m in slices.items()
        },
        "recall10_labse_minus_e5": {
            suffix or "alone": interval(
                hits[f"labse{suffix}"][10] - hits[f"e5-small{suffix}"][10], every)
            for suffix in ("", "+title")
        },
        "recall10_fused_minus_alone": {
            n: interval(hits[f"{n}+title"][10] - hits[n][10], every) for n in MODELS
        },
    }  # fmt: skip
    (OUT / "result.json").write_text(json.dumps(result, indent=1), encoding="utf-8")
    print(json.dumps(result["runs"], indent=1))
    names = list(hits)
    print(f"hard recall@10, {int(hard.sum())} of {len(queries)} queries")
    print(f"{'slice':22}{'n':>5}", end="")
    print("".join(f"{n:>16}" for n in names))
    for s, row in result["recall"].items():
        n = row["title"]["at_10"]["n"]
        print(f"{s:22}{n:>5}" + "".join(f"{row[m]['at_10'].get('value', 0):>16.3f}" for m in names))
    for key in ("recall10_labse_minus_e5", "recall10_fused_minus_alone"):
        print(key, result[key])
    for s in ("all", "tier:low", "held_out"):
        print(s, "minus title", result["recall10_minus_title"][s])


if __name__ == "__main__":
    command, *rest = sys.argv[1:]
    {"pool": build_pool, "run": run, "score": score}[command](*rest)
