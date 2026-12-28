"""Missing-link finder (docs/ai-design.md, feature 1): articles without a Wikidata item, matched to
the item they probably belong to. The encoder proposes, code decides; nothing is merged into gold.

    prepare -> truth + queries -> shard 0..23 -> decide
"""

from babel_lag.paths import DATA

OUT = DATA / "links"
SHARDS = 24
SEED = "babel-links-1"
SNAPSHOT = "2026-11"  # the frozen sitelinks the predictions are made from
HELD_OUT = ("elwiki", "tewiki", "yowiki", "sowiki")
