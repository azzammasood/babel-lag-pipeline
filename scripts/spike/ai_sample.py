"""AI spike, step 1: freeze the test sample (docs/ai-design.md).

Known links from the local slice: human-created, live articles whose Wikidata item also has an
English article. Per language, half are drawn from articles created since 2025 (closer to the
unlinked population) and half from any year. The English title comes from Wikidata
(`wbgetentities`, 50 items per call, 1 call per second). Output: one small committed Parquet file.

    uv run python scripts/spike/ai_sample.py
"""

from __future__ import annotations

import time
from pathlib import Path

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import DeltaTable

from babel_lag.policy import user_agent

OUT = Path("tests/fixtures/ai_sample.parquet")
SILVER = Path("data/lake/silver")
DRAW = 160  # per language and stratum, before the English-article filter
KEEP = 100  # per language and stratum, after it
SEED = "babel-ai-1"

SQL = """
WITH a AS (
  SELECT p.wiki, p.page_title, s.item_id,
         CASE WHEN p.created_at >= TIMESTAMPTZ '2025-01-01 00:00:00+00' THEN 'recent' ELSE 'older'
         END AS stratum
  FROM p JOIN s ON p.wiki = s.wiki AND p.page_title = s.page_title
  WHERE NOT is_redirect AND NOT is_deleted AND NOT created_by_bot
), r AS (
  SELECT *, row_number() OVER (PARTITION BY wiki, stratum
                               ORDER BY md5(? || wiki || page_title)) AS rn
  FROM a
)
SELECT wiki, page_title, item_id, stratum, rn FROM r WHERE rn <= ? ORDER BY wiki, stratum, rn
"""


def english_titles(ids: list[int]) -> dict[int, str]:
    out: dict[int, str] = {}
    with httpx.Client(headers={"User-Agent": user_agent()}, timeout=60) as client:
        for i in range(0, len(ids), 50):
            started = time.monotonic()
            r = client.post(
                "https://www.wikidata.org/w/api.php",
                data={
                    "action": "wbgetentities",
                    "ids": "|".join(f"Q{x}" for x in ids[i : i + 50]),
                    "props": "sitelinks",
                    "sitefilter": "enwiki",
                    "format": "json",
                },
            )
            r.raise_for_status()
            body = r.json()
            if "error" in body:
                raise RuntimeError(f"Wikidata: {body['error'].get('code')}")
            for key, entity in body["entities"].items():
                link = entity.get("sitelinks", {}).get("enwiki")
                if link:
                    out[int(key[1:])] = link["title"]
            time.sleep(max(0.0, 1.0 - (time.monotonic() - started)))
    return out


def main() -> None:
    con = duckdb.connect()
    con.execute("SET memory_limit='4GB'")
    for name, table in (("p", "silver_page_creations"), ("s", "silver_sitelinks")):
        con.register(name, DeltaTable(str(SILVER / table)).to_pyarrow_dataset())
    rows = con.execute(SQL, [SEED, DRAW]).fetchall()
    titles = english_titles(sorted({r[2] for r in rows}))
    kept: dict[tuple[str, str], int] = {}
    out = []
    for wiki, title, item, stratum, _ in rows:
        n = kept.get((wiki, stratum), 0)
        if item not in titles or n >= KEEP:
            continue
        kept[(wiki, stratum)] = n + 1
        out.append(
            {
                "wiki": wiki,
                "stratum": stratum,
                "item_id": item,
                "title": title.replace("_", " "),
                "en_title": titles[item],
            }
        )
    pq.write_table(pa.Table.from_pylist(out), OUT, compression="zstd")
    print(f"drawn {len(rows)}, with an English article {len(titles)} items, kept {len(out)}")
    print({f"{w}/{s}": n for (w, s), n in kept.items() if n < KEEP})


if __name__ == "__main__":
    main()
