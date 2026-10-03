"""
Deterministic synthetic ballpark operations data for the fabricated Las Vegas
Kings 2027 season.

Six datasets — one dimension and five fact tables — covering 81 home dates:
games, ticket scans by gate, concession transactions, staffing shifts, parking
sessions and incident reports. Written as CSV and Parquet to ``data/seed/`` and
committed, so every developer and every CI run tests against the same bytes.

The fixture carries planted defects on purpose. A clean dataset proves a pipeline
runs; this one asks whether it is *right*. See :class:`kingsgen.config.AnomalyPlan`
for the full list and :mod:`kingsgen.concessions` for why none of them is marked
with a flag column.

    from pathlib import Path
    from kingsgen import SeedConfig, build_season, write_season

    frames = build_season(SeedConfig())           # six DataFrames, in memory
    manifest = write_season(Path("data/seed"))    # CSV + Parquet + manifest.json

Everything here is invented. No league, club, vendor or venue data is used.
"""

from __future__ import annotations

from .concessions import build_concession_transactions
from .config import (
    DEFAULT_SEED_DIR,
    SCALE_PROFILES,
    STREAMS,
    AnomalyPlan,
    GeneratorConfigError,
    ScaleProfile,
    SeedConfig,
    resolve_profile,
    stream_rng,
)
from .games import GameContext, build_games, game_contexts
from .incidents import build_incident_reports
from .parking import build_parking_sessions
from .scans import build_ticket_scans
from .season import DATASETS, GAME_KEY, build_season, write_season
from .staffing import build_staffing_shifts
from .writer import (
    GENERATOR_VERSION,
    MANIFEST_NAME,
    build_manifest,
    filename,
    parquet_filename,
    read_manifest,
    sha256,
    write_dataset,
    write_manifest,
)

__all__ = [
    "DATASETS",
    "DEFAULT_SEED_DIR",
    "GAME_KEY",
    "GENERATOR_VERSION",
    "MANIFEST_NAME",
    "SCALE_PROFILES",
    "STREAMS",
    "AnomalyPlan",
    "GameContext",
    "GeneratorConfigError",
    "ScaleProfile",
    "SeedConfig",
    "build_concession_transactions",
    "build_games",
    "build_incident_reports",
    "build_manifest",
    "build_parking_sessions",
    "build_season",
    "build_staffing_shifts",
    "build_ticket_scans",
    "filename",
    "game_contexts",
    "parquet_filename",
    "read_manifest",
    "resolve_profile",
    "sha256",
    "stream_rng",
    "write_dataset",
    "write_manifest",
    "write_season",
]
