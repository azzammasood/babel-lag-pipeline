"""Weekly "Babel report" (brief section 5): an LLM narrates numbers already computed in SQL; it
never computes. $0: an open model on this machine first (`BABEL_LOCAL_LLM_URL`, a llama.cpp server),
then Groq's free plan (`GROQ_API_KEY`) if no local text passes (config/report.yml, ADR-020).

Validation: every number must be one of the facts of the language named just before it (after
rounding to the precision shown) or a global fact, every language must be written with its
official name and code (config/language_names.json, from Wikimedia's site matrix), and ranking words
are allowed only in a sentence naming one of the rankings computed here (and only for languages
on it). A report failing any check is rejected, not cached and not published.
Cached by the hash of the facts, so an unchanged week costs no call. With neither variable set
nothing runs and nothing is published (the report is optional on the site).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import yaml

from babel_lag.paths import CONFIG, DATA, EXPORT

NUM = re.compile(r"(?<![\w.])-?\d[\d,]*(?:\.\d+)?")


MIN_ITEMS = 10_000  # lag rankings only among languages with at least this many covered items
RANKS = {  # list key -> phrase a sentence must contain to rank languages
    "largest_by_covered_items": "largest by covered items",
    "shortest_median_lag": "shortest median lag",
    "longest_median_lag": "longest median lag",
}
RANK_WORD = re.compile(
    r"(?<!at )\b(smallest|largest|shortest|longest|fastest|slowest|highest|lowest|most|least|"
    r"fewest|leads?|leading|top|biggest|best|worst|first|second|third|ranks?|ranked|ahead|"
    r"behind)\b",
    re.IGNORECASE,
)
# numbers in words cannot be checked against the facts, so they are not allowed at all
WORD_NUM = re.compile(
    r"\b(two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|dozens?|hundreds?|"
    r"thousands?|millions?|billions?|half|twice|double|triple)\b",
    re.IGNORECASE,
)
CODE = re.compile(r"\(([a-z][a-z_-]*)\)")


def facts() -> dict[str, Any]:
    """What the report may say: rankings computed here from the export, never by the model."""
    langs = json.loads((EXPORT / "v1" / "languages.json").read_text("utf-8"))
    metrics = json.loads((EXPORT / "v1" / "pipeline_metrics.json").read_text("utf-8"))
    keep = ("language", "items_covered", "coverage_pct", "median_lag_days")
    names = json.loads((CONFIG / "language_names.json").read_text("utf-8"))
    rows = [
        {"name": names.get(r["language"], r["language"]), **{k: r[k] for k in keep}}
        for r in langs["rows"]
    ]
    by_items = sorted(rows, key=lambda r: (-r["items_covered"], r["language"]))
    lagged = sorted(
        (r for r in rows if r["items_covered"] >= MIN_ITEMS and r["median_lag_days"] is not None),
        key=lambda r: (r["median_lag_days"], r["language"]),
    )
    return {
        "reference_set": langs["rows"][0].get("reference_set") if rows else None,
        "languages_total": len(rows),
        "min_items_for_lag_ranking": MIN_ITEMS,
        "largest_by_covered_items": by_items[:6],
        "shortest_median_lag": lagged[:3],
        "longest_median_lag": lagged[::-1][:3],
        "live_events_total": metrics["totals"]["events"],
        "generated_at": langs["generated_at"][:10],
    }


def _brief(f: dict[str, Any]) -> str:
    """The facts as lines the model can copy."""
    out = [
        f"Languages measured: {f['languages_total']:,}",
    ]
    for key, phrase in RANKS.items():
        out.append(f"\nList: {phrase}")
        for r in f[key]:
            lag = r["median_lag_days"]
            out.append(
                f"- {r['name']} ({r['language']}): {r['items_covered']:,} covered items, "
                f"{r['coverage_pct']}% coverage"
                + (f", median lag {lag:,} days" if lag is not None else "")
            )
    return "\n".join(out)


def _closing(f: dict[str, Any]) -> str:
    """Definitions and limits, written by code: models left them out or misread them."""
    return (
        "Median lag is the typical wait between a topic's earliest article in any language and the "
        "language's own article. Lag is measured on Wikipedia only, and the lag lists include only "
        f"languages with at least {MIN_ITEMS:,} covered items. The project has also read "
        f"{f['live_events_total']:,} live Wikipedia events so far."
    )


def _allowed(f: Any) -> set[str]:
    out: set[str] = set()

    def walk(v: Any) -> None:
        if isinstance(v, dict):
            for x in v.values():
                walk(x)
        elif isinstance(v, list):
            for x in v:
                walk(x)
        elif isinstance(v, int | float) and not isinstance(v, bool):
            for form in (str(v), f"{v:,}", str(round(v)), f"{round(v):,}", f"{v:.1f}"):
                out.add(form.replace(",", ""))
        elif isinstance(v, str):
            out.update(n.replace(",", "") for n in NUM.findall(v))

    walk(f)
    return out


def validate(text: str, f: dict[str, Any]) -> list[str]:
    """Problems in the prose (empty list = valid): numbers that are not facts of the language named
    last, wrong language names, language codes not in the facts, and ranking words outside a
    sentence that names a published ranking, or that rank a language not on that ranking."""
    rows = {r["language"]: r for k in RANKS for r in f[k]}
    general = _allowed({k: v for k, v in f.items() if k not in RANKS})
    own = {c: _allowed(r) for c, r in rows.items()}
    bad, current = [], ""
    for m in re.finditer(rf"{CODE.pattern}|{NUM.pattern}", text):
        if code := m.group(1):
            current = code
            if code in rows and not text[: m.start()].rstrip().endswith(rows[code]["name"]):
                bad.append(f"({code}) must follow the name {rows[code]['name']}")
        elif m.group().replace(",", "") not in general | own.get(current, set()):
            bad.append(f"{m.group()} is not a figure of {current or 'the general facts'}")
    bad += [f"number in words: {w}" for w in WORD_NUM.findall(text)]
    lists = {k: {r["language"] for r in f[k]} for k in RANKS}
    known = set().union(*lists.values())
    for sent in re.split(r"(?<=[.!?])\s+", text):
        codes = set(CODE.findall(sent)) | {
            c for c in known if re.search(rf"(?<![\w-]){re.escape(c)}(?![\w-])", sent)
        }
        bad += [f"unknown language ({c})" for c in sorted(codes - known)]
        if RANK_WORD.search(sent):
            named = [k for k, phrase in RANKS.items() if phrase in sent.lower()]
            if not codes:
                bad.append(f"ranking without language codes: {sent[:80]}")
            elif not named:
                bad.append(f"ranking without a published list: {sent[:80]}")
            elif codes - set().union(*(lists[k] for k in named)):
                bad.append(f"language not on the named ranking: {sent[:80]}")
            elif len(named) == 1:  # from the top, in order, no gaps
                said = list(dict.fromkeys(CODE.findall(sent)))
                ranked = [r["language"] for r in f[named[0]]]
                if said != ranked[: len(said)]:
                    bad.append(
                        f"{RANKS[named[0]]} must be told in this order without gaps: "
                        + ", ".join(ranked)
                    )
    return bad


def _envelope(doc: dict[str, Any], langs: dict[str, Any]) -> dict[str, Any]:
    from babel_lag.export.site import CORRECTIONS_URL, ENVELOPE_VERSION, SOURCES, validate

    env = {
        "envelope_version": ENVELOPE_VERSION,
        "dataset": "report",
        "dataset_version": "v1",
        "generated_at": doc["generated_at"],
        "produced_by": langs["produced_by"],  # the run whose numbers the prose narrates
        "window": {"start": None, "end": None, "periods": []},
        "sources": [SOURCES[s] for s in ("history", "sitelinks", "pageviews", "eventstreams")],
        "privacy": {"level": "language", "people": "aggregate-only"},
        "corrections": CORRECTIONS_URL,
        "row_count": 1,
        "rows": [{"text": doc["text"], "model": doc["model"], "facts_sha": doc["facts_sha"],
                  "facts_date": doc["facts_date"], "ai_generated": True,
                  "numbers_validated": True}],
    }  # fmt: skip
    validate(env)
    return env


def _providers(conf: dict[str, Any]) -> list[dict[str, Any]]:
    """The local model, then Groq; each only when its variable is set."""
    out = []
    if url := os.environ.get("BABEL_LOCAL_LLM_URL"):
        chat = f"{url.rstrip('/')}/v1/chat/completions"
        out.append({**conf["local"], "url": chat, "label": f"{conf['local']['name']}, local"})
    if key := os.environ.get("GROQ_API_KEY"):
        headers = {"Authorization": f"Bearer {key}"}
        out.append({**conf["groq"], "headers": headers, "label": f"{conf['groq']['name']}, Groq"})
    return out


def _generate(prompt: str, f: dict[str, Any]) -> tuple[str, str] | None:
    """(text, model) of the first answer that passes `validate`, or None. A rejected answer's
    problems go back to the model with the next request."""
    conf = yaml.safe_load((CONFIG / "report.yml").read_text("utf-8"))
    for p in _providers(conf):
        fix = ""
        for attempt in range(1, p["max_requests"] + 1):
            body = {
                "model": p["name"],
                "messages": [{"role": "user", "content": prompt + fix}],
                "temperature": round(0.2 + 0.1 * (attempt - 1), 1),  # retries vary more
                "seed": attempt,
                "max_tokens": conf["max_tokens"],
                **p["extra"],
            }
            try:
                r = httpx.post(p["url"], timeout=600, headers=p.get("headers"), json=body)
            except httpx.HTTPError as exc:
                print(f"{p['label']} request {attempt}: {type(exc).__name__}")
                continue
            if r.status_code == 402:
                raise RuntimeError(f"{p['label']}: HTTP 402, a possible charge; stopping")
            if r.status_code != 200:  # out of quota or withdrawn: do not insist
                print(f"{p['label']} request {attempt}: HTTP {r.status_code}")
                break
            choice = r.json()["choices"][0]
            text = re.sub(r"<think>.*?</think>", "", choice["message"]["content"] or "", flags=re.S)
            text = f"{text.strip()} {_closing(f)}" if text.strip() else ""
            bad = validate(text, f) if text else ["empty answer"]
            if choice.get("finish_reason") == "length":
                bad.append("cut off: too long")
            if not bad:
                print(f"{p['label']} request {attempt}: passed")
                return text, p["label"]
            print(f"{p['label']} request {attempt}: rejected: {bad[:5]}")
            fix = (
                f"\n\nYour previous draft:\n{text.removesuffix(_closing(f))}\n\n"
                "It was rejected because: "
                + "; ".join(bad[:8])
                + ".\nWrite the whole report again with these fixed. Return only the report."
            )
    return None


def write(out: Path = EXPORT / "v1" / "report.json") -> dict[str, Any] | None:
    if not (os.environ.get("BABEL_LOCAL_LLM_URL") or os.environ.get("GROQ_API_KEY")):
        print("neither BABEL_LOCAL_LLM_URL nor GROQ_API_KEY is set: no report")
        return None
    langs = json.loads((EXPORT / "v1" / "languages.json").read_text("utf-8"))
    f = facts()
    digest = hashlib.sha256(json.dumps(f, sort_keys=True).encode()).hexdigest()[:16]
    cache = DATA / "narrate" / f"{digest}.json"
    doc = json.loads(cache.read_text("utf-8")) if cache.exists() else None
    prompt = (
        "Write a short weekly report (100-160 words, plain prose, no headings or lists) that "
        "compares Wikipedia language editions by coverage and median lag, using only these facts.\n"
        "Rules:\n"
        "- Copy every number exactly as written, with all its digits and decimals. Do not compute, "
        "round or add numbers, write numbers as words, or write dates.\n"
        "- Always write a language as its name and code, as in the facts, e.g. English (en), and "
        "only then its own figures. Finish one language before naming the next.\n"
        "- Rank languages only by a list below, and give that list's name in the same sentence "
        "(largest by covered items, shortest median lag, longest median lag).\n"
        "- Tell each list from its top, in order, without skipping a language.\n"
        "- No causes, explanations or advice.\n"
        "- Start with how many languages are measured.\n\n"
        "Facts:\n" + _brief(f)
    )
    if doc is None and (answer := _generate(prompt, f)):
        text, model = answer
        doc = {"text": text, "model": model, "facts_sha": digest, "facts_date": f["generated_at"],
               "generated_at": datetime.now(UTC).isoformat()}  # fmt: skip
        cache.parent.mkdir(parents=True, exist_ok=True)
        cache.write_text(json.dumps(doc), "utf-8")
    if doc is None:
        print("report rejected: no attempt passed validation; nothing published")
        out.unlink(missing_ok=True)  # never leave an older report behind as if current
        return None
    env = _envelope(doc, langs)
    out.write_text(json.dumps(env, ensure_ascii=False), "utf-8")
    return env
