"""Answers from outside for unlinked articles (docs/ai-design.md, the real test):

- `cx`: Content Translation's public list of published translations names the English source;
- `later`: the item the article has on its Wikipedia today, i.e. linked after the snapshot.

One request at a time, one per second. Only titles that match an unlinked article are kept; user
pages and every other namespace are dropped on arrival, and no translator data is requested.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from babel_lag.links import OUT
from babel_lag.policy import user_agent

SCHEMA = pa.schema([("wiki", pa.string()), ("page_title", pa.string()), ("source", pa.string()),
                    ("item_id", pa.int64()), ("en_title", pa.string())])  # fmt: skip


class _Api:
    def __init__(self) -> None:
        self.client = httpx.Client(headers={"User-Agent": user_agent()}, timeout=90)
        self.last = 0.0
        self.calls = 0

    def __call__(self, wiki: str, **params: Any) -> dict[str, Any]:
        url = f"https://{wiki.removesuffix('wiki').replace('_', '-')}.wikipedia.org/w/api.php"
        for attempt in range(5):
            time.sleep(max(0.0, self.last + 1.0 - time.monotonic()))
            self.last = time.monotonic()
            self.calls += 1
            try:
                r = self.client.post(url, data={**params, "format": "json", "formatversion": 2})
                if r.status_code == 200 and "error" not in (body := r.json()):
                    return body
                wait = int(r.headers.get("retry-after", 0) or 0)
            except httpx.HTTPError:
                wait = 0
            time.sleep(min(120, max(wait, 5 * 2**attempt)))
        raise RuntimeError(f"{wiki}: no answer after 5 attempts ({sorted(params)})")


def _later(api: _Api, wiki: str, titles: list[str]) -> Iterator[dict[str, Any]]:
    for i in range(0, len(titles), 50):
        batch = titles[i : i + 50]
        body = api(wiki, action="query", prop="pageprops", ppprop="wikibase_item",
                   titles="|".join(t.replace("_", " ") for t in batch))  # fmt: skip
        query = body.get("query", {})
        back = {n["to"]: n["from"] for n in query.get("normalized", [])}
        for page in query.get("pages", []):
            item = page.get("pageprops", {}).get("wikibase_item")
            if item:
                title = back.get(page["title"], page["title"]).replace(" ", "_")
                yield {"wiki": wiki, "page_title": title, "source": "later",
                       "item_id": int(item[1:]), "en_title": None}  # fmt: skip


def _cx(api: _Api, wiki: str, wanted: set[str]) -> Iterator[dict[str, Any]]:
    offset = 0
    while True:
        body = api(wiki, action="query", list="cxpublishedtranslations", limit=500, offset=offset,
                   **{"from": "en", "to": wiki.removesuffix("wiki")})  # fmt: skip
        rows = body.get("result", {}).get("translations", [])
        for r in rows:
            title = r["targetTitle"].replace(" ", "_")
            if title in wanted:
                yield {"wiki": wiki, "page_title": title, "source": "cx", "item_id": None,
                       "en_title": r["sourceTitle"].replace("_", " ")}  # fmt: skip
        offset += len(rows)
        if len(rows) < 500:
            return


def collect(out: Path = OUT) -> dict[str, int]:
    queries = duckdb.execute(
        "SELECT wiki, page_title FROM read_parquet(?) WHERE kind = 'unlinked' ORDER BY ALL",
        [(out / "queries.parquet").as_posix()],
    ).fetchall()
    api, rows = _Api(), []
    for wiki in sorted({w for w, _ in queries}):
        titles = [t for w, t in queries if w == wiki]
        found = [*_later(api, wiki, titles), *_cx(api, wiki, set(titles))]
        rows += {(r["source"], r["page_title"]): r for r in found}.values()
        print(f"{wiki}: {len(titles)} unlinked, {len(found)} with an answer, {api.calls} calls")
    pq.write_table(pa.Table.from_pylist(rows, SCHEMA), out / "truth.parquet")
    return {"rows": len(rows), "calls": api.calls}
