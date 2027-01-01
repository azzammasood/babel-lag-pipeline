"""Theme map end to end on made-up articles, with a stand-in encoder (no download)."""

import gzip
import json
from datetime import UTC, date, datetime, timedelta

import jsonschema
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from babel_lag.export.site import _json
from babel_lag.paths import CONTRACTS
from babel_lag.themes import SHARDS, cluster, prepare

KINDS = ("Species of beetle", "Village in Poland", "{} film by Ann Lee", "River in Chile",
         "Spanish painter ({}-1990)", "Asteroid", "Software company", "Mountain in Nepal",
         "Jazz album", "Railway station", "Football club", "Chemical compound", "Bridge in Peru",
         "Court case")  # fmt: skip


def _encode(texts):  # one direction per kind, a little noise
    out = np.zeros((len(texts), 64))
    for i, t in enumerate(texts):
        kind = next(j for j, k in enumerate(KINDS) if k.split()[-1][:4] in t or k.split()[0] in t)
        out[i, kind] = 1
        out[i, 20 + len(t) % 40] = 0.05
    return out


def test_theme_map_end_to_end(tmp_path, monkeypatch):
    day0, n = datetime(2015, 1, 1, tzinfo=UTC), 1400
    pages, out = tmp_path / "pages", tmp_path / "themes"
    pages.mkdir()

    def write(wiki, rows):
        pq.write_table(pa.table({
            "wiki": [wiki] * len(rows), "page_id": [r[0] for r in rows],
            "page_title": [r[1] for r in rows], "created_at": [r[2] for r in rows],
            "created_by_bot": [False] * len(rows), "is_redirect": [False] * len(rows),
            "is_deleted": [False] * len(rows)}), pages / f"pages_{wiki}.parquet")  # fmt: skip

    write("enwiki", [(i, f"T_{i}", day0) for i in range(n)])
    beetles = [i for i in range(n) if i % len(KINDS) == 0]  # Swahili has beetles only, 100 days on
    write("swwiki", [(i, f"S_{i}", day0 + timedelta(days=100)) for i in beetles])
    dump, props = tmp_path / "dump.sql.gz", tmp_path / "props.sql.gz"
    with gzip.open(dump, "wt", encoding="utf-8") as fh:
        fh.writelines(f"({i},{i + 1},'enwiki','T {i}'),\n" for i in range(n))
        fh.writelines(f"({n + i},{i + 1},'swwiki','S {i}'),\n" for i in beetles)
    with gzip.open(props, "wt", encoding="utf-8") as fh:
        for i in range(n):
            text = KINDS[i % len(KINDS)].format(1900 + i % 90)
            fh.write(f"({i},'wikibase-shortdesc','{text} it\\'s | {'x' * (i % 3)}',NULL),\n")
        fh.write("(1399,'disambiguation','',NULL);\n")

    def views(con, wikis, days):
        con.execute("CREATE TABLE silver_pageviews_daily (wiki VARCHAR, page_id BIGINT, "
                    "page_title VARCHAR, day DATE, views BIGINT)")  # fmt: skip
        con.executemany("INSERT INTO silver_pageviews_daily VALUES ('enwiki', ?, ?, ?, 2)",
                        [[i, f"T_{i}", date(2026, 12, 1)] for i in range(n)])  # fmt: skip

    monkeypatch.setattr(prepare, "load_pageviews", views)
    counts = prepare.prepare(pages, dump, props, 1, out)
    assert counts["topics"] == n - 1  # the disambiguation page is out
    texts = pq.read_table(out / "texts.parquet")["text"].to_pylist()
    assert not any(c.isdigit() for t in texts for c in t) and any("it's |" in t for t in texts)

    monkeypatch.setattr(cluster, "KS", (12, 14))
    monkeypatch.setattr(cluster, "FIT", 3000)
    monkeypatch.setattr(cluster, "SAMPLE", 2000)
    for k in range(SHARDS):
        cluster.encode(k, _encode, out)
    summary = cluster.cluster(out)
    assert summary["ships"]
    for name in ("themes", "theme_gaps"):  # what publish will export
        schema = json.loads((CONTRACTS / f"{name}_row.schema.json").read_text("utf-8"))
        for row in pq.read_table(out / f"gold/gold_{name}.parquet").to_pylist():
            jsonschema.validate({k: _json(v) for k, v in row.items()}, schema)
    gaps = pq.read_table(out / "gold/gold_theme_gaps.parquet").to_pylist()
    bug = next(r for r in gaps if "beetle" in r["theme"])
    assert (bug["covered"], bug["coverage_pct"], bug["median_lag_days"]) == (100, 100.0, 100.0)
    assert bug["views_without_article"] == 0
    assert sum(r["covered"] for r in gaps) == 100
    other = next(r for r in gaps if "asteroid" in r["theme"])
    assert other["median_lag_days"] is None and other["views_without_article"] == 200
