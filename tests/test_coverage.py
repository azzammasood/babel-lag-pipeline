"""Time to coverage on a made-up history with known rates (no download)."""

import json
from datetime import UTC, datetime

import jsonschema
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from babel_lag.coverage import TEST, TUNE, fit, month
from babel_lag.coverage.curves import chance, hazard, reached
from babel_lag.export.site import _json
from babel_lag.paths import CONTRACTS

END = month(2026, 10)


def _write(path, rows, items):
    path.mkdir()
    pq.write_table(pa.table({"item_id": pa.array([r[0] for r in rows], pa.int64()),
                             "wiki": [r[1] for r in rows],
                             "month": pa.array([r[2] for r in rows], pa.int16())}),
                   path / "coverage.parquet")  # fmt: skip
    pq.write_table(pa.table({"item_id": pa.array([i[0] for i in items], pa.int64()),
                             "first_month": pa.array([i[1] for i in items], pa.int16()),
                             "origin": [i[2] for i in items]}), path / "items.parquet")  # fmt: skip
    pq.write_table(pa.table({"last_created_at": [datetime(2026, 11, 1, 5, tzinfo=UTC)]}),
                   path / "meta.parquet")  # fmt: skip


@pytest.fixture(scope="module")
def history(tmp_path_factory):
    """Topics that French has reach Swahili at 3% a month, others at 0.3%; the age has no effect."""
    rng, rows, items = np.random.default_rng(3), [], []
    for i in range(1, 8001):
        b = int(rng.integers(120, END - 1))
        items.append((i, b, "enwiki"))
        rows.append((i, "enwiki", b))
        french = i % 3 == 0
        if french:
            rows.append((i, "frwiki", b))
        for wiki in fit.load_slice()["languages"]:
            at = b + int(rng.geometric(0.03 if french else 0.003))
            if at <= END:
                rows.append((i, f"{wiki}wiki", at))
    tmp = tmp_path_factory.mktemp("coverage")
    _write(tmp / "full", rows, items)
    _write(tmp / "cut", [r for r in rows if r[2] <= TEST], [i for i in items if i[1] <= TEST])
    return tmp


def test_nothing_after_the_cutoff_is_used(history, monkeypatch):
    monkeypatch.setattr(fit, "TRAIN_WAITING", 1500)
    full, cut = fit.History(history / "full"), fit.History(history / "cut")
    cut.end = TEST
    p = []
    for h in (full, cut):  # the same predictions whether or not the future exists
        s = h.snapshot(TEST, TEST, 2000, salt=1)
        est = fit.train(h, "logistic", TEST)
        p.append((s["item_id"], s["x"], fit.predict(est, s["x"])))
    for a, b in zip(*p, strict=True):
        np.testing.assert_allclose(a, b, rtol=1e-6)


def test_kaplan_meier_by_hand():
    d, r = np.array([0.0, 1, 0, 2]), np.array([10.0, 10, 8, 4])
    v, lo, hi = reached(d, r, 3)
    assert v == pytest.approx(1 - 0.9 * 0.5) and lo < v < hi
    assert chance(hazard(d, r), np.array([1]), 2)[0] == pytest.approx(0.5)  # ages 2 and 3


def test_fit_end_to_end(history, monkeypatch):
    monkeypatch.setattr(fit, "TRAIN_WAITING", 3000)
    monkeypatch.setattr(fit, "SCORE_WAITING", 6000)
    monkeypatch.setattr(fit, "REPLAYS", (TUNE, TEST))
    monkeypatch.setattr(fit, "CANDIDATES", ("logistic",))
    src = history / "full"
    out = fit.fit(src, src / "gold")
    assert out["ships"] and out["snapshot"] == "2026-10"
    assert list(out["status"].values()).count("reliable") >= 15
    for name in ("curves", "estimates", "eval"):  # what publish will export
        schema = json.loads((CONTRACTS / f"coverage_{name}_row.schema.json").read_text("utf-8"))
        for row in pq.read_table(src / f"gold/gold_coverage_{name}.parquet").to_pylist():
            jsonschema.validate({k: _json(v) for k, v in row.items()}, schema)
    truth = {"1": 1 - 0.997**12}  # only topics without French are in one language
    rows = pq.read_table(src / "gold/gold_coverage_estimates.parquet").to_pylist()
    got = [r["chance_12m"] for r in rows if r["languages_band"] == "1" and r["chance_12m"]]
    assert np.mean(got) == pytest.approx(truth["1"], rel=0.25)
