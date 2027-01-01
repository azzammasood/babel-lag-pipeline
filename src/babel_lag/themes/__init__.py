"""Theme gap map (docs/ai-design.md, feature 3): topics grouped by what their English descriptions
mean, then coverage, lag and unmet interest per theme and language.

    prepare -> encode 0..11 -> cluster
"""

from babel_lag.paths import DATA

OUT = DATA / "themes"
SHARDS = 12
