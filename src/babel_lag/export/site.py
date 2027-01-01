"""Versioned JSON export (Keystone's envelope pattern): `data/export/v1/<dataset>.json`.

Rows come from the dbt marts on DuckDB; `produced_by` comes from the run (pipeline.produced). Every
document is validated against contracts/export_envelope.schema.json and the dataset's row schema.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import jsonschema

from babel_lag.paths import CONTRACTS, DATA, EXPORT

ENVELOPE_VERSION = "1.1"
CORRECTIONS_URL = "https://github.com/azzammasood/babel-lag-pipeline/issues"
SOURCES = {
    "history": {"name": "MediaWiki history dumps (Wikimedia, CC0)",
                "url": "https://dumps.wikimedia.org/other/mediawiki_history/", "terms": "CC0"},
    "sitelinks": {"name": "Wikidata wb_items_per_site dump (Wikimedia, CC0)",
                  "url": "https://dumps.wikimedia.org/wikidatawiki/latest/", "terms": "CC0"},
    "pageviews": {"name": "Pageview complete dumps (Wikimedia, CC0)",
                  "url": "https://dumps.wikimedia.org/other/pageview_complete/", "terms": "CC0"},
    "wikidata_api": {"name": "Wikidata API (wbgetentities: article to item, CC0 data)",
                     "url": "https://www.wikidata.org/w/api.php", "terms": "CC0"},
    "wikipedia_api": {"name": "Wikipedia APIs (article items, published translations; titles only)",
                      "url": "https://www.mediawiki.org/wiki/API:Main_page",
                      "terms": "CC BY-SA 4.0"},
    "shortdesc": {"name": "English Wikipedia short descriptions",
                  "url": "https://dumps.wikimedia.org/enwiki/latest/",
                  "terms": "CC BY-SA 4.0"},
    "eventstreams": {"name": "Wikimedia EventStreams (recentchange, revision-create, page-create)",
                     "url": "https://stream.wikimedia.org/v2/stream/",
                     "terms": "Wikimedia Foundation; see "
                     "https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams"},
}  # fmt: skip
DATASETS = {
    "languages": ("mart_language_index", ["history", "sitelinks", "pageviews"], "language"),
    "live": ("mart_live_hourly", ["eventstreams"], "wiki"),
    # batch output of the backfill (not profile-specific): read from the lake when it exists
    "backtests": ("gold_backtests", ["history", "sitelinks"], "item"),
    "update_lag": ("gold_update_lag", ["history", "sitelinks"], "language"),
    "spreading": ("gold_live_spread", ["eventstreams", "wikidata_api"], "item"),
    # missing-link finder (docs/ai-design.md), a separate workflow
    "link_languages": ("gold_link_languages", ["history", "sitelinks", "wikipedia_api"],
                       "language"),
    "link_candidates": ("gold_link_candidates", ["history", "sitelinks", "wikipedia_api"], "item"),
    "link_eval": ("gold_link_eval", ["history", "sitelinks", "wikipedia_api"], "language"),
    # time to coverage (docs/ai-design.md), a separate workflow
    "coverage_curves": ("gold_coverage_curves", ["history", "sitelinks"], "language"),
    "coverage_estimates": ("gold_coverage_estimates", ["history", "sitelinks"], "language"),
    "coverage_eval": ("gold_coverage_eval", ["history", "sitelinks"], "language"),
    # theme gap map (docs/ai-design.md), a separate workflow
    "themes": ("gold_themes", ["history", "sitelinks", "pageviews", "shortdesc"], "item"),
    "theme_gaps": ("gold_theme_gaps", ["history", "sitelinks", "pageviews", "shortdesc"],
                   "language"),
}  # fmt: skip
MAY_BE_EMPTY = {"spreading", "link_candidates"}  # nothing spreading, or no language passed


BATCH_COLUMNS = {
    "backtests": ("item_id", "wiki", "created_at", "first_created_at", "lag_days", "languages"),
    "update_lag": ("wiki", "items_with_event", "items_first", "items_followed", "updated_pct",
                   "median_follow_lag_days", "reference_set"),
    "spreading": ("item_id", "wiki", "created_at", "first_created_at", "lag_hours", "languages"),
    "link_languages": None,  # None: the columns of its row schema
    "link_candidates": None,
    "link_eval": None,
    "coverage_curves": None,
    "coverage_estimates": None,
    "coverage_eval": None,
    "themes": None,
    "theme_gaps": None,
}  # fmt: skip


def _json(v: Any) -> Any:
    if isinstance(v, datetime):
        return (v if v.tzinfo else v.replace(tzinfo=UTC)).astimezone(UTC).isoformat()
    if isinstance(v, date):
        return v.isoformat()
    if isinstance(v, Decimal):
        return float(v)
    return v


def mart_rows(model: str) -> list[dict[str, Any]]:
    import duckdb

    con = duckdb.connect(str(DATA / "warehouse" / "babel.duckdb"), read_only=True)
    con.execute("SET TimeZone = 'UTC'")
    res = con.sql(f"SELECT * FROM main.{model}")
    cols = res.columns
    rows = [dict(zip(cols, r, strict=True)) for r in res.fetchall()]
    con.close()
    return rows


def validate(doc: dict[str, Any]) -> None:
    schema = json.loads((CONTRACTS / "export_envelope.schema.json").read_text("utf-8"))
    jsonschema.validate(doc, schema, format_checker=jsonschema.FormatChecker())
    if doc["row_count"] != len(doc["rows"]):
        raise jsonschema.ValidationError("row_count does not match rows")
    row_schema = CONTRACTS / f"{doc['dataset']}_row.schema.json"
    if row_schema.exists():
        v = jsonschema.Draft202012Validator(
            json.loads(row_schema.read_text("utf-8")),
            format_checker=jsonschema.Draft202012Validator.FORMAT_CHECKER,
        )
        for i, row in enumerate(doc["rows"]):
            err = next(v.iter_errors(row), None)
            if err is not None:
                raise jsonschema.ValidationError(f"{doc['dataset']} row {i}: {err.message}")


def write_all(produced: dict[str, Any], out: Path = EXPORT / "v1") -> dict[str, int]:
    produced = {k: v for k, v in produced.items() if k != "reason"}
    out.mkdir(parents=True, exist_ok=True)
    counts = {}
    for dataset, (model, sources, level) in DATASETS.items():
        if dataset in BATCH_COLUMNS:  # batch gold (data-gold) and the live topic table
            from babel_lag.lake import delta

            if not delta.exists(model):
                continue  # not computed yet: nothing to publish (never an empty file)
            src = delta.read(model).to_pylist()
            keep = BATCH_COLUMNS[dataset]
            if keep is None:
                schema = CONTRACTS / f"{dataset}_row.schema.json"
                keep = json.loads(schema.read_text("utf-8"))["required"]
            raw = [{k: r[k] for k in keep} for r in src]
        else:
            raw = mart_rows(model)
        rows = [{k: _json(v) for k, v in r.items()} for r in raw]
        if not rows and dataset not in MAY_BE_EMPTY:
            # an empty export would overwrite the last good release asset
            raise RuntimeError(f"export {dataset}: 0 rows from {model}; nothing published")
        key = {"live": "hour", "spreading": "created_at"}.get(dataset)
        times = sorted(r[key] for r in rows) if key else []
        doc = {
            "envelope_version": ENVELOPE_VERSION,
            "dataset": dataset,
            "dataset_version": "v1",
            "generated_at": datetime.now(UTC).isoformat(),
            "produced_by": produced,
            "window": {
                "start": times[0] if times else None,
                "end": times[-1] if times else None,
                "periods": [],
            },  # fmt: skip
            "sources": [SOURCES[s] for s in sources],
            "privacy": {"level": level, "people": "aggregate-only"},
            "corrections": CORRECTIONS_URL,
            "row_count": len(rows),
            "rows": sorted(rows, key=lambda r: tuple(str(v) for v in r.values())),
        }
        validate(doc)
        (out / f"{dataset}.json").write_text(json.dumps(doc, ensure_ascii=False), "utf-8")
        counts[dataset] = len(rows)
    return counts
