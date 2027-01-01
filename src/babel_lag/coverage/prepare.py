"""`coverage.parquet`: one row per (item, Wikipedia) with the month of its first eligible article,
and `items.parquet`: each item's first month and the Wikipedia it began in."""

from __future__ import annotations

from pathlib import Path

from babel_lag.coverage import OUT
from babel_lag.links.prepare import SQL as LINKS_SQL
from babel_lag.links.prepare import _count, open_history

SQL = {
    "live": LINKS_SQL["live"],  # the exclusions of the core lag metric
    "firsts": """
        SELECT s.item_id, l.wiki, min(l.created_at) AS created_at
        FROM live l JOIN links s ON s.wiki = l.wiki AND s.page_title = l.page_title
        GROUP BY s.item_id, l.wiki""",
    "coverage": """
        SELECT item_id, wiki, CAST((year(created_at) - 2001) * 12 + month(created_at) - 1
                                   AS SMALLINT) AS month
        FROM firsts""",
    "items": """
        SELECT item_id, min(month) AS first_month, arg_min(wiki, (created_at, wiki)) AS origin
        FROM (SELECT f.*, c.month FROM firsts f JOIN coverage c USING (item_id, wiki))
        GROUP BY item_id""",
    "meta": "SELECT max(created_at) AS last_created_at FROM live",
}


def prepare(pages: Path, dump: Path, out: Path = OUT) -> dict[str, int]:
    out.mkdir(parents=True, exist_ok=True)
    db = out / "prepare.duckdb"
    con, counts = open_history(pages, dump, db)
    for name, sql in SQL.items():
        con.execute(f"CREATE TABLE {name} AS {sql}")
        counts[name] = _count(con, name)
    for name in ("coverage", "items", "meta"):
        con.execute(f"COPY {name} TO '{(out / f'{name}.parquet').as_posix()}' (FORMAT parquet)")
    con.close()
    db.unlink()
    return counts
