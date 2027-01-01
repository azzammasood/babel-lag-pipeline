r"""Inputs of the theme map, built in DuckDB:

- `topics.parquet`: topics with an English description, their text, title and views;
- `texts.parquet`: the distinct texts to encode;
- `cells.parquet`: which slice languages have each of those topics, and how late;
- `totals.parquet`: how many topics there are with and without a description.
"""

from __future__ import annotations

from pathlib import Path

from babel_lag.backfill import load_pageviews, wikipedias
from babel_lag.links.prepare import SQL as LINKS_SQL
from babel_lag.links.prepare import _count, open_history
from babel_lag.policy import load_slice
from babel_lag.themes import OUT, SHARDS

# One tuple per line: (page, 'name', 'value', sortkey). Only two properties are read.
PROPS_SQL = r"""
WITH raw AS (
  SELECT regexp_extract(line,
           '^\((\d+),''(wikibase-shortdesc|disambiguation)'',''((?:[^''\\]|\\.)*)''',
           ['page', 'name', 'value']) AS x
  FROM read_csv(?, columns = {'line': 'VARCHAR'}, delim = '\x01', quote = '', escape = '',
                header = false, auto_detect = false, ignore_errors = true)
  WHERE starts_with(line, '(')
    AND (contains(line, '''wikibase-shortdesc''') OR contains(line, '''disambiguation'''))
)
SELECT CAST(x.page AS BIGINT) AS page_id, x.name AS name,
       regexp_replace(x.value, '\\(.)', '\1', 'g') AS value
FROM raw WHERE x.page <> ''
"""

SQL = {
    "live": LINKS_SQL["live"],
    "first_here": """
        SELECT s.item_id, l.wiki, min(l.created_at) AS created_at
        FROM live l JOIN links s ON s.wiki = l.wiki AND s.page_title = l.page_title
        GROUP BY s.item_id, l.wiki""",
    "items": """
        SELECT item_id, min(created_at) AS first_created_at, arg_min(wiki, (created_at, wiki))
               AS origin, count(*) AS languages
        FROM first_here GROUP BY item_id""",
    "views": """
        SELECT s.item_id, CAST(sum(v.views) AS BIGINT) AS views
        FROM silver_pageviews_daily v JOIN links s USING (wiki, page_title)
        GROUP BY s.item_id""",
    # brackets that hold digits, then numbers with their endings, then spare spaces
    "described": r"""
        SELECT s.item_id, any_value(p.page_title ORDER BY p.page_id) AS title,
               any_value(trim(regexp_replace(regexp_replace(regexp_replace(left(d.value, 200),
                 '\([^)]*\d[^)]*\)', ' ', 'g'), '\d+(st|nd|rd|th|s)?', ' ', 'g'), '\s+', ' ', 'g'))
                 ORDER BY p.page_id) AS text
        FROM pages p
        JOIN links s ON s.wiki = 'enwiki' AND p.wiki = 'enwiki' AND s.page_title = p.page_title
        JOIN items USING (item_id)
        JOIN props d ON d.page_id = p.page_id AND d.name = 'wikibase-shortdesc'
        WHERE NOT p.is_redirect AND NOT p.is_deleted
          AND p.page_id NOT IN (SELECT page_id FROM props WHERE name = 'disambiguation')
        GROUP BY s.item_id""",
    "texts": f"""
        SELECT CAST(row_number() OVER (ORDER BY text) - 1 AS INTEGER) AS text_id, text,
               count(*) AS topics,
               CAST((row_number() OVER (ORDER BY text) - 1) % {SHARDS} AS INTEGER) AS shard
        FROM described WHERE length(text) >= 3 GROUP BY text""",
    "topics": """
        SELECT d.item_id, t.text_id, replace(d.title, '_', ' ') AS title,
               coalesce(v.views, 0) AS views
        FROM described d JOIN texts t USING (text) LEFT JOIN views v USING (item_id)""",
    "cells": """
        SELECT f.item_id, f.wiki, i.languages >= 2 AND i.origin <> f.wiki AS followed,
               epoch(f.created_at - i.first_created_at) / 86400.0 AS lag_days
        FROM first_here f JOIN slice USING (wiki) JOIN items i USING (item_id)
        JOIN topics USING (item_id)""",
    "totals": """
        SELECT (SELECT count(*) FROM items) AS topics_all,
               (SELECT count(*) FROM topics) AS topics_described,
               (SELECT min(day) FROM silver_pageviews_daily) AS views_from,
               (SELECT max(day) FROM silver_pageviews_daily) AS views_to""",
}


def prepare(pages: Path, dump: Path, props: Path, days: int = 7, out: Path = OUT) -> dict[str, int]:
    out.mkdir(parents=True, exist_ok=True)
    db = out / "prepare.duckdb"
    con, counts = open_history(pages, dump, db)
    dump.unlink()
    con.execute(f"CREATE TABLE props AS {PROPS_SQL}", [props.as_posix()])
    props.unlink()
    load_pageviews(con, sorted(wikipedias()), days)
    con.execute("CREATE TABLE slice (wiki VARCHAR)")
    con.executemany("INSERT INTO slice VALUES (?)",
                    [[f"{code}wiki"] for code in load_slice()["languages"]])  # fmt: skip
    counts["props"] = _count(con, "props")
    for name, sql in SQL.items():
        con.execute(f"CREATE TABLE {name} AS {sql}")
        counts[name] = _count(con, name)
    for name in ("topics", "texts", "cells", "totals"):
        con.execute(f"COPY {name} TO '{(out / f'{name}.parquet').as_posix()}' (FORMAT parquet)")
    con.close()
    db.unlink()
    return counts
