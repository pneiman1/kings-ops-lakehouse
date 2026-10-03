"""
Serialization, and the rules that make the output byte-identical.

Determinism is not free here. Four things had to be pinned.

**One float format for every float column.** Every float the builders produce is
rounded to two decimals, so ``%.2f`` is lossless for all of them. Without a fixed
format, CSV floats are written via ``repr``, which is stable for identical input
but makes the CSV and Parquet copies of a dataset disagree the moment a value
needs three decimals to round-trip.

**Whole-second timestamps, one ISO format.** ``%Y-%m-%dT%H:%M:%S`` has no
sub-second field; if a builder ever produced a microsecond component, Parquet
would keep it and CSV would silently drop it, and the two files would stop being
two views of one dataset. :mod:`kingsgen.util` keeps everything on whole seconds
so the format is lossless rather than merely consistent.

**``\\n`` line endings, explicitly.** The default is ``os.linesep`` on some paths,
which means a fixture generated on Windows does not match the committed hashes.

**Nothing about the run goes in the manifest.** No timestamp, no hostname, no
duration. A manifest carrying the time it was written cannot be byte-identical
across runs, and then the one file that is supposed to prove the output is
reproducible is the only file that never is.

The manifest hashes the CSV copy of each dataset. Parquet is written and tested
for self-consistency, but it is not what the committed hashes cover: Parquet
bytes depend on the Arrow version that wrote them, and pinning the committed
fixture to a pyarrow build would make ``pip install -U pyarrow`` look like data
corruption. CSV is the format the fixture is reviewed in, so CSV is the format it
is checksummed in.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .config import SeedConfig

# Bumped by hand when a change to the builders is meant to move the output. It
# lands in the manifest, so a stale data/seed shows up as a version mismatch
# naming the intent rather than as an unexplained hash diff.
GENERATOR_VERSION = "1.0.0"

CSV_DIR = "csv"
PARQUET_DIR = "parquet"
MANIFEST_NAME = "manifest.json"

TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S"
FLOAT_FORMAT = "%.2f"

# Parquet written at a fixed version with a fixed compression codec. Defaults
# move between pyarrow releases; an explicit pair at least makes the local copies
# comparable to each other.
PARQUET_VERSION = "2.6"
PARQUET_COMPRESSION = "snappy"


def filename(dataset: str) -> str:
    """Manifest-relative path of the checksummed (CSV) copy of a dataset."""
    return f"{CSV_DIR}/{dataset}.csv"


def parquet_filename(dataset: str) -> str:
    return f"{PARQUET_DIR}/{dataset}.parquet"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_dataset(frame: pd.DataFrame, dataset: str, out_dir: Path) -> dict[str, Path]:
    """Write one dataset as CSV and Parquet. Returns the paths written."""
    csv_path = out_dir / filename(dataset)
    parquet_path = out_dir / parquet_filename(dataset)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    parquet_path.parent.mkdir(parents=True, exist_ok=True)

    frame.to_csv(
        csv_path,
        index=False,
        lineterminator="\n",
        date_format=TIMESTAMP_FORMAT,
        float_format=FLOAT_FORMAT,
    )
    # Via Arrow rather than frame.to_parquet so no pandas index or dtype
    # metadata rides along; the schema is then a function of the columns alone.
    table = pa.Table.from_pandas(frame, preserve_index=False)
    pq.write_table(
        table,
        parquet_path,
        compression=PARQUET_COMPRESSION,
        version=PARQUET_VERSION,
        write_statistics=True,
        store_schema=False,
    )
    return {"csv": csv_path, "parquet": parquet_path}


def build_manifest(
    cfg: SeedConfig, frames: dict[str, pd.DataFrame], out_dir: Path
) -> dict[str, Any]:
    """Row counts, hashes and the anomaly expectations, for the files in ``out_dir``."""
    datasets: dict[str, Any] = {}
    for dataset, frame in frames.items():
        path = out_dir / filename(dataset)
        datasets[dataset] = {
            "row_count": int(len(frame)),
            "columns": list(frame.columns),
            "csv": filename(dataset),
            "parquet": parquet_filename(dataset),
            "sha256": sha256(path),
        }

    plan = cfg.anomalies
    shifts = len(frames["staffing_shifts"]) if "staffing_shifts" in frames else 0
    return {
        "generator_version": GENERATOR_VERSION,
        "seed": cfg.seed,
        "scale": cfg.scale.name,
        "season": 2027,
        "seeded_anomalies": {
            "late_transactions": plan.late_txn_count,
            "duplicate_transaction_ids": plan.duplicate_txn_count,
            "offline_stand_backfill": plan.offline_backfill_count,
            "offline_stand_id": plan.offline_stand_id,
            "offline_stand_game_index": plan.offline_stand_game_index,
            "null_staff_id_shifts": plan.null_staff_id_rows(shifts),
            "rain_delay_game_index": plan.rain_delay_game_index,
            "rain_delay_minutes": plan.rain_delay_minutes,
            "weather_hold_incidents": plan.rain_delay_incident_count,
        },
        "datasets": datasets,
    }


def write_manifest(manifest: dict[str, Any], out_dir: Path) -> Path:
    path = out_dir / MANIFEST_NAME
    path.parent.mkdir(parents=True, exist_ok=True)
    # sort_keys keeps the file stable under dict-insertion-order changes, and the
    # trailing newline keeps it a well-formed text file for git.
    path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return path


def read_manifest(seed_dir: Path) -> dict[str, Any]:
    path = seed_dir / MANIFEST_NAME
    if not path.exists():
        raise FileNotFoundError(
            f"no manifest at {path}; run scripts/generate_seed_data.py to create one"
        )
    return json.loads(path.read_text(encoding="utf-8"))
