"""Inputs of the missing-link finder, built in DuckDB from the page facts of every Wikipedia, the
frozen November sitelinks of the slice and the latest sitelinks dump:

- `queries.parquet`: unlinked articles, plus known links whose link is hidden (the test set);
- `pool.parquet`: items with a live English article that existed in November;
- `linked.parquet`: (wiki, item) pairs already taken in November;
- `lag_base.parquet`: per slice article, its creation and its item's first article anywhere;
- `item_first.parquet`: first article anywhere, for items in the pool.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from babel_lag.backfill import SITELINKS_SQL, _con, wikipedias
from babel_lag.links import OUT, SEED, SHARDS
from babel_lag.policy import load_slice

HIDDEN = 750  # known links per language and stratum (created since 2025, older)

SQL = {
    # Titles of the history snapshot; the same exclusions as the core lag metric.
    "live": """
        SELECT wiki, page_title, created_at FROM pages
        WHERE NOT is_redirect AND NOT is_deleted AND NOT created_by_bot""",
    "queries": f"""
        WITH a AS (
          SELECT l.wiki, l.page_title, l.created_at, n.item_id,
                 l.created_at >= TIMESTAMPTZ '2025-01-01 00:00:00+00' AS recent
          FROM live l JOIN slice USING (wiki)
          LEFT JOIN november n ON n.wiki = l.wiki AND n.page_title = l.page_title
        ), known AS (
          SELECT *, row_number() OVER (PARTITION BY wiki, recent
                                       ORDER BY md5('{SEED}' || wiki || page_title)) AS rn
          FROM a WHERE item_id IS NOT NULL
        ), q AS (
          SELECT wiki, page_title, created_at, 'unlinked' AS kind, CAST(NULL AS BIGINT) AS item_id,
                 false AS removed
          FROM a WHERE item_id IS NULL
          UNION ALL
          SELECT wiki, page_title, created_at, 'hidden', item_id,
                 md5('{SEED}-none' || wiki || page_title) < '8' AS removed
          FROM known WHERE rn <= {HIDDEN}
        )
        SELECT CAST(row_number() OVER (ORDER BY wiki, kind, page_title) - 1 AS INTEGER) AS q, *
        FROM q""",
    "pool": f"""
        SELECT s.item_id, replace(p.page_title, '_', ' ') AS title, p.created_at,
               CAST(s.item_id % {SHARDS} AS INTEGER) AS shard
        FROM links s JOIN pages p ON p.wiki = s.wiki AND p.page_title = s.page_title
        WHERE s.wiki = 'enwiki' AND NOT p.is_redirect AND NOT p.is_deleted
          AND s.item_id <= (SELECT max(item_id) FROM november)""",
    "linked": "SELECT DISTINCT wiki, item_id FROM november",
    "firsts": """
        SELECT s.item_id, min(l.created_at) AS first_created_at, count(*) AS languages
        FROM live l JOIN links s ON s.wiki = l.wiki AND s.page_title = l.page_title
        GROUP BY s.item_id""",
    "lag_base": """
        SELECT s.wiki, s.item_id, l.created_at, f.first_created_at, f.languages
        FROM live l JOIN slice USING (wiki)
        JOIN links s ON s.wiki = l.wiki AND s.page_title = l.page_title
        JOIN firsts f ON f.item_id = s.item_id""",
    "item_first": "SELECT f.* FROM firsts f JOIN pool USING (item_id)",
}


def _count(con: Any, table: str) -> int:
    return con.execute(f"SELECT count(*) FROM {table}").fetchall()[0][0]


def open_history(pages: Path, dump: Path, db: Path) -> tuple[Any, dict[str, int]]:
    """A database with the view `pages` (every Wikipedia) and the table `links` (the dump)."""
    db.unlink(missing_ok=True)
    con = _con()
    con.execute(f"ATTACH '{db.as_posix()}' AS a")
    con.execute("USE a")
    wikis = sorted(wikipedias())
    files = [p.as_posix() for p in sorted(pages.glob("pages_*.parquet"))
             if p.stem.removeprefix("pages_") in wikis]  # fmt: skip
    con.execute("CREATE VIEW pages AS SELECT * FROM read_parquet([" +
                ", ".join(f"'{f}'" for f in files) + "])")  # fmt: skip
    con.execute(f"CREATE TABLE links AS {SITELINKS_SQL}", [dump.as_posix(), wikis])
    return con, {"wikis": len(files), "links": _count(con, "links")}


def prepare(pages: Path, november: Path, dump: Path, out: Path = OUT) -> dict[str, int]:
    out.mkdir(parents=True, exist_ok=True)
    db = out / "prepare.duckdb"
    con, counts = open_history(pages, dump, db)
    con.execute(f"CREATE TABLE november AS SELECT * FROM read_parquet('{november.as_posix()}')")
    con.execute("CREATE TABLE slice (wiki VARCHAR)")
    con.executemany("INSERT INTO slice VALUES (?)",
                    [[f"{code}wiki"] for code in load_slice()["languages"]])  # fmt: skip
    for name, sql in SQL.items():
        con.execute(f"CREATE TABLE {name} AS {sql}")
        counts[name] = _count(con, name)
    for name in ("queries", "pool", "linked", "lag_base", "item_first"):
        order = "ORDER BY q" if name == "queries" else ""
        con.execute(f"COPY (SELECT * FROM {name} {order}) TO "
                    f"'{(out / f'{name}.parquet').as_posix()}' (FORMAT parquet)")  # fmt: skip
    con.close()
    db.unlink()
    return counts
