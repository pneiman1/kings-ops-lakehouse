"""
Builds a whole season and writes it out.

The order below is the dependency order, not a preference: ``games`` is built
first because every fact builder needs :class:`~kingsgen.games.GameContext`, and
nothing else depends on anything else. Each builder draws from its own named
random stream, so this order is documentation rather than load-bearing — adding a
dataset or reordering these calls does not change any other dataset's output.
That isolation is the single property that makes the committed fixture
reviewable: a change to the concession builder produces a diff in exactly one
file.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd

from .concessions import build_concession_transactions
from .config import SeedConfig
from .games import build_games, game_contexts
from .incidents import build_incident_reports
from .parking import build_parking_sessions
from .scans import build_ticket_scans
from .staffing import build_staffing_shifts
from .writer import build_manifest, write_dataset, write_manifest

# Dataset names, in write order. ``games`` first so that anything reading the
# directory sequentially has the dimension before the facts that reference it.
DATASETS: tuple[str, ...] = (
    "games",
    "ticket_scans",
    "concession_transactions",
    "staffing_shifts",
    "parking_sessions",
    "incident_reports",
)

# Every fact table carries this, and every value in it must appear in games.
GAME_KEY = "game_id"


def build_season(cfg: SeedConfig) -> dict[str, pd.DataFrame]:
    """All six datasets for one season, keyed by dataset name."""
    games = build_games(cfg)
    contexts = game_contexts(games, cfg)
    return {
        "games": games,
        "ticket_scans": build_ticket_scans(cfg, contexts),
        "concession_transactions": build_concession_transactions(cfg, contexts),
        "staffing_shifts": build_staffing_shifts(cfg, contexts),
        "parking_sessions": build_parking_sessions(cfg, contexts),
        "incident_reports": build_incident_reports(cfg, contexts),
    }


def write_season(out_dir: Path, cfg: SeedConfig | None = None) -> dict[str, Any]:
    """Generate a season, write CSV + Parquet + manifest, return the manifest."""
    cfg = cfg or SeedConfig()
    out_dir = Path(out_dir)
    frames = build_season(cfg)
    for dataset in DATASETS:
        write_dataset(frames[dataset], dataset, out_dir)
    manifest = build_manifest(cfg, {d: frames[d] for d in DATASETS}, out_dir)
    write_manifest(manifest, out_dir)
    return manifest
