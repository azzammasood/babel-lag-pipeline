"""Candidates per article: LaBSE cosine and romanised-title similarity against one shard of the
pool. English title vectors are cached as int8 (keyed by model and shard), so a rerun encodes
only new titles; cached and fresh vectors go through the same rounding."""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from babel_lag.links import OUT, SEED
from babel_lag.paths import CONFIG

TOP = 10
SCALE = 300.0  # unit-vector components to int8 (|x| <= 0.42; larger ones are clipped)
Encoder = Callable[[list[str]], np.ndarray]


def model() -> dict[str, Any]:
    return json.loads((CONFIG / "ai_models.json").read_text("utf-8"))["labse"]


def labse(where: Path) -> Encoder:
    """The pinned LaBSE on ONNX Runtime (CPU): CLS token, dense layer, tanh, unit length."""
    import onnxruntime as ort
    from safetensors.numpy import load_file
    from tokenizers import Tokenizer

    from babel_lag.dumps.fetch import download

    spec, paths = model(), {}
    for pinned in spec["files"]:
        target = where / pinned["path"]
        url = f"https://huggingface.co/{spec['repo']}/resolve/{spec['revision']}/{pinned['path']}"
        download(url, target)
        with target.open("rb") as fh:
            if hashlib.file_digest(fh, "sha256").hexdigest() != pinned["sha256"]:
                raise RuntimeError(f"{pinned['path']} does not match its pinned SHA-256")
        paths[target.name] = target
    tok = Tokenizer.from_file(str(paths["tokenizer.json"]))
    tok.enable_truncation(64)
    tok.enable_padding(pad_id=tok.token_to_id("[PAD]"), pad_token="[PAD]")
    session = ort.InferenceSession(str(paths["model.onnx"]), providers=["CPUExecutionProvider"])
    wanted = {i.name for i in session.get_inputs()}
    dense = load_file(paths["model.safetensors"])
    weight, bias = dense["linear.weight"].T, dense["linear.bias"]

    def encode(texts: list[str]) -> np.ndarray:
        enc = tok.encode_batch(texts)
        feed = {
            "input_ids": np.array([e.ids for e in enc], dtype=np.int64),
            "attention_mask": np.array([e.attention_mask for e in enc], dtype=np.int64),
            "token_type_ids": np.array([e.type_ids for e in enc], dtype=np.int64),
        }
        hidden = session.run(None, {k: v for k, v in feed.items() if k in wanted})[0]
        return np.tanh(hidden[:, 0] @ weight + bias)

    return encode


def vectors(texts: list[str], encode: Encoder, batch: int = 64) -> np.ndarray:
    """int8 unit vectors; similar lengths are batched together to save padding."""
    out: np.ndarray | None = None
    order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
    for start in range(0, len(order), batch):
        ids = order[start : start + batch]
        v = encode([texts[i] for i in ids])
        v = v / np.linalg.norm(v, axis=1, keepdims=True)
        if out is None:
            out = np.zeros((len(texts), v.shape[1]), dtype=np.int8)
        out[ids] = np.clip(np.rint(v * SCALE), -127, 127).astype(np.int8)
        if start // batch % 500 == 0:
            print(f"encoded {start + len(ids):,} of {len(texts):,}", flush=True)
    return out if out is not None else np.zeros((0, 768), dtype=np.int8)


def _unit(v: np.ndarray) -> np.ndarray:
    f = v.astype(np.float32)
    return f / np.maximum(np.linalg.norm(f, axis=1, keepdims=True), 1e-6)


def _rows(path: Path, sql: str) -> list[tuple]:
    return duckdb.execute(sql, [path.as_posix()]).fetchall()


def encode_queries(encode: Encoder, out: Path = OUT) -> int:
    titles = [r[0].replace("_", " ") for r in _rows(
        out / "queries.parquet", "SELECT page_title FROM read_parquet(?) ORDER BY q")]  # fmt: skip
    np.save(out / "query_vectors.npy", vectors(titles, encode))
    return len(titles)


def _title_model(out: Path) -> Any:
    """Romanised character n-grams, weighted by one fixed sample of the pool, so scores are
    comparable between shards."""
    from anyascii import anyascii
    from sklearn.feature_extraction.text import TfidfVectorizer

    sql = f"SELECT title FROM read_parquet(?) ORDER BY md5('{SEED}' || item_id) LIMIT 200000"
    sample = [r[0] for r in _rows(out / "pool.parquet", sql)]
    model = TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 4), sublinear_tf=True, min_df=2,
                            max_features=300_000, dtype=np.float32)  # fmt: skip
    model.fit(anyascii(t).lower() for t in sample)
    return lambda texts: model.transform(anyascii(t).lower() for t in texts)


def shard(k: int, encode: Encoder | None, out: Path = OUT, block: int = 500) -> dict[str, Any]:
    pool = duckdb.execute(
        "SELECT item_id, title FROM read_parquet(?) WHERE shard = ? ORDER BY item_id",
        [(out / "pool.parquet").as_posix(), k],
    ).fetchall()
    ids, titles = np.array([r[0] for r in pool], dtype=np.int64), [r[1] for r in pool]

    started = time.perf_counter()
    cache = out / f"vectors_{model()['revision'][:8]}_{k:02d}.parquet"
    known: dict[tuple[int, str], bytes] = {}
    if cache.exists():
        known = {(i, t): v for i, t, v in _rows(cache, "SELECT * FROM read_parquet(?)")}
    missing = [j for j, row in enumerate(pool) if row not in known]
    if missing and encode is None:
        raise RuntimeError(f"shard {k}: {len(missing)} titles are not cached and no encoder given")
    fresh = vectors([titles[j] for j in missing], encode) if missing else None
    dim = fresh.shape[1] if fresh is not None else len(next(iter(known.values())))
    emb = np.zeros((len(pool), dim), dtype=np.int8)
    if fresh is not None:
        emb[missing] = fresh
    for j, row in enumerate(pool):
        if row in known:
            emb[j] = np.frombuffer(known[row], dtype=np.int8)
    known.clear()
    pq.write_table(pa.table({"item_id": ids, "title": titles,
                             "vector": pa.array([v.tobytes() for v in emb], pa.binary(dim))}),
                   cache, compression="none")  # fmt: skip
    seconds_encode = time.perf_counter() - started

    started = time.perf_counter()
    queries = [r[0].replace("_", " ") for r in _rows(
        out / "queries.parquet", "SELECT page_title FROM read_parquet(?) ORDER BY q")]  # fmt: skip
    p, q = _unit(emb), _unit(np.load(out / "query_vectors.npy"))
    del emb
    to_ngrams = _title_model(out)
    pt, qt = to_ngrams(titles).T.tocsc(), to_ngrams(queries).tocsr()
    parts = []
    top = min(TOP, len(pool) - 1)
    for start in range(0, len(queries), block):
        cos = q[start : start + block] @ p.T
        lex = (qt[start : start + block] @ pt).toarray()
        n = len(cos)
        picks = np.concatenate([np.argpartition(-cos, top, axis=1)[:, :top],
                                np.argpartition(-lex, top, axis=1)[:, :top]], axis=1)  # fmt: skip
        rows = np.repeat(np.arange(n), picks.shape[1])
        pairs = np.unique(np.stack([rows, picks.ravel()], axis=1), axis=0)
        r, c = pairs[:, 0], pairs[:, 1]
        parts.append(pa.table({"q": (r + start).astype(np.int32), "item_id": ids[c],
                               "cos": cos[r, c].astype(np.float32),
                               "lex": lex[r, c].astype(np.float32)}))  # fmt: skip
    table = pa.concat_tables(parts)
    pq.write_table(table, out / f"candidates_{k:02d}.parquet", compression="zstd")
    info = {"shard": k, "titles": len(pool), "encoded": len(missing), "rows": table.num_rows,
            "seconds_encode": round(seconds_encode, 1),
            "seconds_score": round(time.perf_counter() - started, 1)}  # fmt: skip
    (out / f"info_{k:02d}.json").write_text(json.dumps(info), "utf-8")
    return info
