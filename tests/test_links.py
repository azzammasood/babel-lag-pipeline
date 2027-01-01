"""Missing-link finder end to end on made-up articles, with a stand-in encoder (no download)."""

import gzip
import json
import random
import zlib
from datetime import UTC, datetime, timedelta

import duckdb
import jsonschema
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from babel_lag.export.site import _json
from babel_lag.links import SHARDS, retrieve
from babel_lag.links.decide import decide, wilson
from babel_lag.links.prepare import prepare
from babel_lag.links.truth import SCHEMA
from babel_lag.paths import CONTRACTS


def _encode(texts):
    out = np.zeros((len(texts), 256))
    for i, t in enumerate(texts):
        t = f" {t.lower()} "
        for j in range(len(t) - 2):
            out[i, zlib.crc32(t[j : j + 3].encode()) % 256] += 1
    return out


def test_links_end_to_end(tmp_path):
    rnd = random.Random(1)
    words = ["".join(rnd.choices("abdefgiklmnorstuwy", k=6)) for _ in range(4000)]
    titles = [f"{words[2 * i].title()}_{words[2 * i + 1]}" for i in range(2000)]
    day0 = datetime(2015, 1, 1, tzinfo=UTC)
    pages, november = tmp_path / "pages", []
    pages.mkdir()
    dump = [f"({i},{i + 1},'enwiki','{t.replace('_', ' ')}')," for i, t in enumerate(titles)]

    def write(wiki, rows):
        table = pa.table({
            "wiki": [wiki] * len(rows), "page_id": list(range(len(rows))),
            "page_title": [r[0] for r in rows], "created_at": [r[1] for r in rows],
            "created_by_bot": [False] * len(rows),
            "is_redirect": [t.startswith("Redirect") for t, _ in rows],
            "is_deleted": [False] * len(rows)})  # fmt: skip
        pq.write_table(table, pages / f"pages_{wiki}.parquet")

    write("enwiki", [(t, day0 + timedelta(days=i % 900)) for i, t in enumerate(titles)])
    for wiki, start in (("swwiki", 0), ("sowiki", 300)):  # tuning, held out
        rows = [(titles[i] + "a", day0 + timedelta(days=2000 + 3 * i)) for i in range(start, 900)]
        rows += [(f"Redirect_{wiki}", day0), (f"Zzqx_{wiki}_vvj", day0)]
        write(wiki, rows)
        for i in range(start, 800):  # articles 800-899 have no item in November
            november.append({"item_id": i + 1, "wiki": wiki, "page_title": titles[i] + "a"})
        # item 1500 is taken by another article of this language
        november.append({"item_id": 1500, "wiki": wiki, "page_title": "Elsewhere"})
    november.append({"item_id": 2000, "wiki": "swwiki", "page_title": "Last"})
    dump += [f"(0,{r['item_id']},'{r['wiki']}','{r['page_title'].replace('_', ' ')}'),"
             for r in november]  # fmt: skip
    pq.write_table(pa.Table.from_pylist(november), tmp_path / "november.parquet")
    with gzip.open(tmp_path / "dump.sql.gz", "wt", encoding="utf-8") as fh:
        fh.write("\n".join(dump) + "\n")

    out = tmp_path / "links"
    counts = prepare(pages, tmp_path / "november.parquet", tmp_path / "dump.sql.gz", out)
    assert counts["pool"] == 2000
    truth = [{"wiki": w, "page_title": titles[i] + "a", "source": "cx", "item_id": None,
              "en_title": titles[i].replace("_", " ")}
             for w in ("swwiki", "sowiki") for i in range(800, 890)]  # fmt: skip
    truth.append({"wiki": "swwiki", "page_title": titles[895] + "a", "source": "later",
                  "item_id": 5000, "en_title": None})  # fmt: skip
    pq.write_table(pa.Table.from_pylist(truth, SCHEMA), out / "truth.parquet")

    retrieve.encode_queries(_encode, out)
    for k in range(SHARDS):
        retrieve.shard(k, _encode, out)
    before = pq.read_table(out / "candidates_00.parquet")
    again = retrieve.shard(0, None, out)  # everything comes from the cache now
    assert again["encoded"] == 0 and pq.read_table(out / "candidates_00.parquet").equals(before)

    summary = decide(out)
    assert summary["status"] == {"sowiki": "reliable", "swwiki": "reliable"}
    rows = duckdb.sql(f"FROM '{(out / 'gold/gold_link_candidates.parquet').as_posix()}'")
    listed = {(r[0], r[1]): r[3] for r in rows.fetchall()}
    right = sum(item == titles.index(title[:-1]) + 1
                for (_, title), item in listed.items() if title[:-1] in titles)  # fmt: skip
    assert right >= 0.95 * len(listed) and len(listed) > 150
    assert ("swwiki", titles[895] + "a") not in listed  # linked since: no longer missing
    assert not any(t.startswith("Redirect") for _, t in listed)
    assert len({(w, item) for (w, _), item in listed.items()}) == len(listed)
    taken = {(r["wiki"], r["item_id"]) for r in november}
    assert not any((w, item) in taken for (w, _), item in listed.items())
    for name in ("link_languages", "link_candidates", "link_eval"):  # what publish will export
        schema = json.loads((CONTRACTS / f"{name}_row.schema.json").read_text("utf-8"))
        rows = pq.read_table(out / f"gold/gold_{name}.parquet").to_pylist()
        for row in rows:
            jsonschema.validate({k: _json(v) for k, v in row.items()}, schema)
    lag = duckdb.sql("SELECT median_lag_days, median_lag_days_if_linked FROM "
                     f"'{(out / 'gold/gold_link_languages.parquet').as_posix()}'").fetchall()  # fmt: skip
    assert all(b > a for a, b in lag)  # the missing articles are the newest ones here


def test_wilson():
    p, low, high = wilson(45, 50)
    assert (p, round(low, 3), round(high, 3)) == (0.9, 0.786, 0.957)
