#!/usr/bin/env python3
"""
Regenerate the committed ballpark operations fixture in data/seed/.

    python scripts/generate_seed_data.py                    # rewrite data/seed
    python scripts/generate_seed_data.py --check            # verify, write nothing
    python scripts/generate_seed_data.py --scale medium -o /tmp/kings
    python scripts/generate_seed_data.py --seed 7 -o /tmp/alt

``--check`` is the mode that matters in review. It regenerates into a temporary
directory and compares the resulting CSV hashes against the committed manifest,
so "did you regenerate after changing the generator?" has an answer instead of a
judgement call. It writes nothing and exits non-zero on drift, naming the dataset
that moved.

Why data/seed is committed rather than generated on demand
----------------------------------------------------------
A fixture every developer has to build before the tests pass is a fixture that is
subtly different for every developer, and the first symptom is a test that fails
on one laptop. Committing it makes the data a reviewable part of the repository:
a change to the generator shows up as a manifest diff — row counts and hashes —
in the same pull request as the code change that caused it.
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
# Importable from a clean checkout with no editable install. Resolves normally
# once `pip install -e .[dev]` has run; this is for the contributor who just
# cloned the repo and ran the script.
sys.path.insert(0, str(REPO_ROOT / "src"))

from kingsgen import (  # noqa: E402  - sys.path setup must precede the import
    DATASETS,
    DEFAULT_SEED_DIR,
    SCALE_PROFILES,
    AnomalyPlan,
    SeedConfig,
    build_manifest,
    build_season,
    filename,
    read_manifest,
    resolve_profile,
    sha256,
    write_dataset,
    write_manifest,
)

LOGGER = logging.getLogger("kingsgen.cli")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate deterministic synthetic Las Vegas Kings ballpark operations data.",
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        type=Path,
        default=REPO_ROOT / DEFAULT_SEED_DIR,
        help="Destination directory (default: data/seed under the repo root).",
    )
    parser.add_argument(
        "--scale",
        choices=sorted(SCALE_PROFILES),
        default="small",
        help="Row volume per game. Every profile generates the full 81-date schedule.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=SeedConfig().seed,
        help="Master seed. The same seed and scale always produce identical bytes.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Regenerate into a temp directory and diff CSV hashes against the "
        "committed manifest. Writes nothing; exits 1 on drift.",
    )
    parser.add_argument(
        "--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"]
    )
    return parser.parse_args(argv)


def generate(cfg: SeedConfig, out_dir: Path) -> dict[str, Any]:
    """Build the season and write it to ``out_dir``, logging as it goes."""
    LOGGER.info("building season: seed=%d scale=%s", cfg.seed, cfg.scale.name)
    frames = build_season(cfg)
    for dataset in DATASETS:
        write_dataset(frames[dataset], dataset, out_dir)
        LOGGER.info("%-26s %8d rows", dataset, len(frames[dataset]))
    manifest = build_manifest(cfg, {d: frames[d] for d in DATASETS}, out_dir)
    write_manifest(manifest, out_dir)
    return manifest


def check(cfg: SeedConfig, seed_dir: Path) -> int:
    """Compare a fresh build against the committed manifest. Returns an exit code."""
    try:
        committed = read_manifest(seed_dir)
    except FileNotFoundError as exc:
        LOGGER.error("%s", exc)
        return 1

    drift: list[str] = []
    with tempfile.TemporaryDirectory(prefix="kingsgen-check-") as tmp:
        fresh = generate(cfg, Path(tmp))
        for dataset in DATASETS:
            path = seed_dir / filename(dataset)
            if not path.exists():
                drift.append(f"{dataset}: {path} is missing")
                continue
            on_disk = sha256(path)
            recorded = committed["datasets"].get(dataset, {}).get("sha256")
            if on_disk != recorded:
                drift.append(f"{dataset}: committed file does not match committed manifest")
            elif on_disk != fresh["datasets"][dataset]["sha256"]:
                drift.append(
                    f"{dataset}: regenerates differently "
                    f"({committed['datasets'][dataset]['row_count']} committed rows, "
                    f"{fresh['datasets'][dataset]['row_count']} fresh)"
                )

    for key in ("seed", "scale", "seeded_anomalies", "generator_version"):
        if committed.get(key) != fresh[key]:
            drift.append(
                f"manifest.{key}: committed {committed.get(key)!r} != current {fresh[key]!r}"
            )

    if drift:
        LOGGER.error("data/seed is stale:")
        for line in drift:
            LOGGER.error("  - %s", line)
        LOGGER.error("run: python scripts/generate_seed_data.py")
        return 1

    LOGGER.info("data/seed is current: %d datasets match", len(DATASETS))
    return 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=args.log_level,
        format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
        stream=sys.stdout,
    )
    cfg = SeedConfig(seed=args.seed, scale=resolve_profile(args.scale), anomalies=AnomalyPlan())

    if args.check:
        return check(cfg, args.output_dir)

    out_dir = args.output_dir
    if out_dir.exists():
        # Files from a previous run under a dataset name that no longer exists
        # would otherwise survive forever, unreferenced by the manifest and
        # silently picked up by anything globbing the directory.
        for path in sorted(out_dir.iterdir()):
            shutil.rmtree(path) if path.is_dir() else path.unlink()

    manifest = generate(cfg, out_dir)
    LOGGER.info("written to %s", out_dir)
    LOGGER.info(
        "row counts: %s",
        json.dumps({d: manifest["datasets"][d]["row_count"] for d in DATASETS}),
    )
    return 0


if __name__ == "__main__":
    # Deliberately not `raise SystemExit(main())`. This script is also invoked
    # from job runners that treat any SystemExit — including SystemExit(0) — as a
    # task failure, which reports a clean run as INTERNAL_ERROR. Only raise on a
    # genuine failure.
    _rc = main()
    if _rc != 0:
        raise SystemExit(_rc)
