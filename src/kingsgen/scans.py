"""
Admission scans, by gate.

The arrival burst is the reason this dataset is in the fixture. Gates open 90
minutes out, the bulk of the crowd scans in a roughly 25-minute window about half
an hour before first pitch, and the rate then collapses into a thin late tail.
A watermark tuned for the burst is wrong for the tail and one tuned for the tail
buffers the burst — that is a real design tension, and a dataset with uniformly
distributed arrivals hides it completely.

Two correlations are deliberate and both break the independence assumption that
makes streaming examples easy.

**Lateness is a property of the gate, not of the row.** The three outfield gates
run handheld scanners that drop off the venue network and bulk-upload minutes
later; the turnstile gates are wired and report in under a second. So the
``ingested_ts - scan_ts`` lag is drawn from a different distribution depending on
``gate``, which means a global lateness percentile is wrong for every gate
individually.

**One game's arrival curve has a hole in it.** On the weather-hold game
(:attr:`~kingsgen.config.AnomalyPlan.rain_delay_game_index`) nobody is admitted
between the hold and the resume: scans that would have landed inside the window
are pushed past its end and arrive in a second compressed burst. The result is a
bimodal curve with a hard-edged gap, which is exactly what defeats a session-gap
heuristic, a peak detector, or any interpolation over a missing interval. The
hold is not flagged on the scan rows — ``games.delay_minutes`` says a delay
happened, and the gap has to be found in the scan timestamps.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from . import reference as ref
from .config import SeedConfig
from .games import GameContext
from .util import MINUTE, concat_columns, ids, minutes_to_seconds, pick, to_timestamps

# Three-component arrival mixture, in minutes relative to scheduled first pitch:
# the main burst, the early-and-organized, and the late tail.
ARRIVAL_SHARES = np.array([0.60, 0.25, 0.15])
MAIN_BURST = (-32.0, 9.0)
EARLY_ARRIVERS = (-62.0, 17.0)
LATE_TAIL = (19.0, 22.0)
LATEST_ARRIVAL_MIN = 130.0

# Upload lag. Handhelds are gamma-distributed with a long right tail; turnstiles
# report in well under a second.
HANDHELD_LAG_SHAPE = 1.6
HANDHELD_LAG_SCALE_MIN = 2.4
TURNSTILE_LAG_MIN = (0.02, 0.35)

# Mean minutes between the resume and a held guest getting through the gate.
RESUME_BURST_SCALE_MIN = 11.0

SCANNERS_PER_GATE = 12


def build_ticket_scans(cfg: SeedConfig, contexts: list[GameContext]) -> pd.DataFrame:
    """One row per admission scan, for every game in the season."""
    rng = cfg.rng("ticket_scans")

    gates = np.array(ref.values(ref.GATES, 0), dtype=object)
    gate_p = ref.weights(ref.GATES, 1)
    is_handheld_by_gate = {row[0]: row[2] for row in ref.GATES}
    section_low = {row[0]: row[3] for row in ref.GATES}
    section_high = {row[0]: row[4] for row in ref.GATES}

    media = ref.values(ref.TICKET_MEDIA, 0)
    media_p = ref.weights(ref.TICKET_MEDIA, 1)
    results = ref.values(ref.SCAN_RESULTS, 0)
    result_p = ref.weights(ref.SCAN_RESULTS, 1)

    parts: list[dict[str, np.ndarray]] = []

    for ctx in contexts:
        n = max(1, int(round(ctx.turnstile_attendance * cfg.scale.scan_rate)))

        component = rng.choice(3, size=n, p=ARRIVAL_SHARES)
        offset_min = np.where(
            component == 0,
            rng.normal(*MAIN_BURST, size=n),
            np.where(
                component == 1,
                rng.normal(*EARLY_ARRIVERS, size=n),
                rng.normal(*LATE_TAIL, size=n),
            ),
        )
        offset_min = np.minimum(offset_min, LATEST_ARRIVAL_MIN)
        scan_s = ctx.first_pitch_s + minutes_to_seconds(offset_min)
        # Nobody scans in before the gate opens. Clamping rather than redrawing
        # keeps the row count a pure function of attendance, which is what makes
        # the committed row counts reproducible without pinning the RNG stream.
        scan_s = np.maximum(scan_s, ctx.gates_open_s)

        if ctx.delay_minutes and ctx.delay_start_s is not None:
            scan_s = _hold_admissions(rng, scan_s, ctx)

        gate = pick(rng, gates, gate_p, n)
        handheld = np.array([is_handheld_by_gate[g] for g in gate])

        lag_min = np.where(
            handheld,
            rng.gamma(HANDHELD_LAG_SHAPE, HANDHELD_LAG_SCALE_MIN, size=n),
            rng.uniform(*TURNSTILE_LAG_MIN, size=n),
        )

        low = np.array([section_low[g] for g in gate])
        high = np.array([section_high[g] for g in gate])
        seat_section = low + (rng.random(n) * (high - low + 1)).astype(np.int64)

        scanner = rng.integers(1, SCANNERS_PER_GATE + 1, size=n)
        device_id = np.array(
            [f"SCNR-{g}-{s:02d}" for g, s in zip(gate, scanner, strict=True)], dtype=object
        )

        parts.append(
            {
                "scan_id": ids(f"SCN-{ctx.game_id}-", n),
                "game_id": np.full(n, ctx.game_id, dtype=object),
                "gate": gate,
                "device_type": np.where(handheld, "HANDHELD", "TURNSTILE"),
                "device_id": device_id,
                "ticket_medium": pick(rng, media, media_p, n),
                "scan_result": pick(rng, results, result_p, n),
                "seat_section": seat_section,
                "scan_ts": to_timestamps(scan_s),
                "ingested_ts": to_timestamps(scan_s + minutes_to_seconds(lag_min)),
            }
        )

    scans = concat_columns(parts)
    return scans.sort_values(["game_id", "scan_ts", "scan_id"], kind="stable").reset_index(
        drop=True
    )


def _hold_admissions(
    rng: np.random.Generator, scan_s: np.ndarray, ctx: GameContext
) -> np.ndarray:
    """Push every arrival inside the weather hold to after the resume.

    A hard edge, not a thinning: no guest is admitted while the tarp is on. The
    displaced crowd comes back through in an exponential burst off the resume,
    so the second lobe is steeper than the first — which is what makes the curve
    genuinely bimodal rather than merely shifted.
    """
    start_s = ctx.delay_start_s
    end_s = start_s + ctx.delay_minutes * MINUTE
    held = (scan_s >= start_s) & (scan_s < end_s)
    count = int(held.sum())
    if not count:
        return scan_s
    scan_s = scan_s.copy()
    scan_s[held] = end_s + minutes_to_seconds(
        rng.exponential(RESUME_BURST_SCALE_MIN, size=count)
    )
    return scan_s
