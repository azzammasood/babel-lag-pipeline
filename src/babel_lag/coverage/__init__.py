"""Time to coverage (docs/ai-design.md, feature 2): how long topics wait for each language.
Kaplan-Meier curves, and a discrete-time hazard model that ships only where its backtest passes.

    prepare -> fit
"""

from babel_lag.paths import DATA

OUT = DATA / "coverage"


def month(year: int, m: int) -> int:
    """Months are counted from January 2001 = 0. A cutoff month is included whole."""
    return (year - 2001) * 12 + m - 1


def label(m: int) -> str:
    return f"{2001 + m // 12}-{m % 12 + 1:02d}"


TUNE, TEST = month(2022, 10), month(2023, 10)
REPLAYS = tuple(month(y, 10) for y in range(2019, 2025))  # the test cutoff is one of them
STEP, STEPS = 6, 4  # half-years, scored to 24 months
HUBS = ("enwiki", "dewiki", "frwiki", "eswiki", "ruwiki", "itwiki", "ptwiki", "zhwiki", "jawiki",
        "arwiki", "arzwiki", "fawiki", "idwiki")  # fmt: skip
