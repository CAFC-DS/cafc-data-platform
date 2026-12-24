"""One-off check: can per-60-minutes-ball-in-play (p60bip) physical figures be
rebuilt from the match totals we store, or must SkillCorner's own p60bip be
pulled too? SkillCorner's p60bip is the ball-in-play figure per 60 BIP
minutes (column <metric>_full_bip_p60bip). Ball in play = in possession (tip)
+ out of possession (otip), so the rebuild is
(metric_full_tip + metric_full_otip) / (minutes_full_tip + minutes_full_otip) * 60.
Compares per (match, player). API only; writes nothing.

    python -m python.extract.skillcorner.check_normalisation --edition 1569
"""
from __future__ import annotations

import argparse

import pandas as pd

from . import config, fetch
from .client import Client

METRICS = ["total_distance", "hsr_distance", "sprint_distance", "hi_count"]


def compare(client, edition_id: int, metrics: list[str] = METRICS) -> pd.DataFrame:
    totals, _ = fetch.fetch_physical(client, edition_id)
    p60 = client.pages_cursor("/physical/", {**fetch.PHYSICAL_PARAMS, "average_per": "p60bip",
                                             "competition_edition": edition_id})
    t = pd.DataFrame(totals).set_index(["match_id", "player_id"])
    p = pd.DataFrame(p60).set_index(["match_id", "player_id"])
    bip = t["minutes_full_tip"].astype(float) + t["minutes_full_otip"].astype(float)
    out = []
    for m in metrics:
        rebuilt = (t[f"{m}_full_tip"].astype(float) + t[f"{m}_full_otip"].astype(float)) / bip * 60
        theirs = p[f"{m}_full_bip_p60bip"].astype(float).reindex(rebuilt.index)
        ok = rebuilt.notna() & theirs.notna() & (theirs.abs() > 0)
        rel = ((rebuilt[ok] - theirs[ok]).abs() / theirs[ok].abs())
        out.append({"metric": m, "rows": int(ok.sum()), "median_rel_err": rel.median(),
                    "p99_rel_err": rel.quantile(0.99), "max_rel_err": rel.max()})
    return pd.DataFrame(out)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--edition", type=int, default=1569)
    a = ap.parse_args()
    print(compare(Client(config.SKILLCORNER_API_KEY, config.SKILLCORNER_BASE_URL), a.edition).to_string())
