"""Kaplan-Meier by topic age, per language, exact over every topic (monthly life table)."""

from __future__ import annotations

from typing import Any

import numpy as np

MAX_AGE = 420  # months


class Cube:
    """Counts per language: covered[b, m] = topics begun elsewhere in month b and covered in m;
    begun[b] = topics begun elsewhere in month b; start = the language's first article."""

    def __init__(self, con: Any, langs: list[str], end: int) -> None:
        n = end + 1
        self.langs, self.end = langs, end
        every = np.zeros(n)
        for b, k in con.execute("SELECT first_month, count(*) FROM items "
                                f"WHERE first_month <= {end} GROUP BY 1").fetchall():  # fmt: skip
            every[b] = k
        self.covered = np.zeros((len(langs), n, n))
        self.begun = np.tile(every, (len(langs), 1))
        self.start = np.zeros(len(langs), int)
        rows = con.execute(f"""
            SELECT c.wiki, i.first_month, c.month, i.origin = c.wiki, count(*)
            FROM coverage c JOIN items i USING (item_id) JOIN langs USING (wiki)
            WHERE c.month <= {end} GROUP BY ALL""").fetchall()
        for wiki, b, m, born_here, k in rows:
            lang = langs.index(wiki)
            if born_here:
                self.begun[lang, b] -= k
            else:
                self.covered[lang, b, m] += k
        for wiki, m in con.execute("SELECT wiki, min(month) FROM coverage JOIN langs USING (wiki) "
                                   "GROUP BY 1").fetchall():  # fmt: skip
            self.start[langs.index(wiki)] = m

    def table(self, lang: int, cutoff: int, window: int | None) -> tuple[np.ndarray, np.ndarray]:
        """Events and topics at risk by age, from months up to the cutoff only."""
        n = cutoff + 1
        d = self.covered[lang, :n, :n]
        before = np.cumsum(d, axis=1) - d
        b, m = np.arange(n)[:, None], np.arange(n)[None, :]
        use = (m >= b) & (m >= self.start[lang])
        if window:
            use &= m > cutoff - window
        ages = np.broadcast_to(m - b, (n, n))[use]
        risk = (self.begun[lang, :n][:, None] - before)[use]
        return (np.bincount(ages, d[use], minlength=MAX_AGE),
                np.bincount(ages, risk, minlength=MAX_AGE))  # fmt: skip

    def pace(self, lang: int, cutoff: int) -> float:
        """Share of waiting topics covered per month over the last 12 months."""
        d, r = self.table(lang, cutoff, 12)
        return float(d.sum() / max(r.sum(), 1.0))


def hazard(d: np.ndarray, r: np.ndarray) -> np.ndarray:
    """Monthly rates by age. Ages nobody has reached yet take the rate of the last 12 that were."""
    h = np.divide(d, r, out=np.zeros_like(d), where=r > 0)
    seen = np.flatnonzero(r > 0)
    if len(seen):
        last = seen[-12:]
        h[seen[-1] + 1 :] = d[last].sum() / r[last].sum()
    return h


def chance(h: np.ndarray, age: np.ndarray, months: int) -> np.ndarray:
    """P(covered within `months` | still waiting at `age`)."""
    s = np.concatenate([[0.0], np.cumsum(np.log1p(-np.minimum(h, 1 - 1e-12)))])
    top = len(h)
    return 1 - np.exp(s[np.minimum(age + months + 1, top)] - s[np.minimum(age + 1, top)])


def reached(d: np.ndarray, r: np.ndarray, months: int) -> tuple[float, float, float]:
    """Kaplan-Meier share reached within `months`, with the 95% log-log Greenwood interval."""
    d, r = d[: months + 1], r[: months + 1]
    ok = r > 0
    s = float(np.prod(1 - d[ok] / r[ok]))
    var = float(np.sum(d[ok] / (r[ok] * np.maximum(r[ok] - d[ok], 1))))
    if not 0 < s < 1:
        return 1 - s, 1 - s, 1 - s
    z = 1.96 * np.sqrt(var) / abs(np.log(s))
    return 1 - s, 1 - s ** np.exp(-z), 1 - s ** np.exp(z)
