"""
Game-day staffing shifts: scheduled versus actual.

Holding both is the only reason this dataset is interesting. A shift table with
only the schedule answers "what did we plan to spend". The pair answers "what did
we spend, and where did the variance come from", which is the question labor cost
per fan is downstream of. The variance is not symmetric and that is on purpose:
people clock in a few minutes early and clock out well late, because the
concourse does not empty on schedule. A model that treats actual hours as
scheduled hours plus noise will under-forecast every game.

Role start and end offsets are spread deliberately wide — grounds crew in five
hours before first pitch, cleaning crew out five and a half hours after it — so
that labor cost is something other than headcount times a flat rate.

The planted defect: roughly 2% of rows have no ``staff_id``
-----------------------------------------------------------
An unfilled position, or a badge nobody scanned. The exact count is resolved once
for the whole season from
:attr:`~kingsgen.config.AnomalyPlan.null_staff_id_rate` and that many rows are
chosen without replacement, so the number is a number rather than an
expectation — a test can assert it.

These rows are why a labor-cost aggregation cannot be written as an inner join to
a staff dimension (it would silently drop 2% of the cost) and why
``COUNT(DISTINCT staff_id)`` is the wrong headcount. The shift still has a role,
a department, hours, and a cost; only the person is unknown. Dropping the row
loses real money, which is the trap.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from . import reference as ref
from .config import SeedConfig
from .games import GameContext
from .util import MINUTE, concat_columns, ids, minutes_to_seconds, money, pick, to_timestamps

# Clock-in drift: a tight cluster a few minutes early, with a late tail.
CLOCK_IN_DRIFT_MIN = (-6.0, 9.0)
# Clock-out drift: positive mean, wide. Almost always over, almost never under.
CLOCK_OUT_DRIFT_MIN = (12.0, 18.0)
# Share of a weather hold that the staff is held over for. A delay does not send
# anyone home early; it extends the night for most of the roster.
DELAY_HOLDOVER_SHARE = (0.55, 0.95)

SECONDS_PER_HOUR = 3600.0


def build_staffing_shifts(cfg: SeedConfig, contexts: list[GameContext]) -> pd.DataFrame:
    """One row per scheduled game-day shift, with actual clock times."""
    rng = cfg.rng("staffing_shifts")

    roles = np.array(ref.values(ref.STAFF_ROLES, 0), dtype=object)
    role_p = ref.weights(ref.STAFF_ROLES, 2)
    role_meta = {row[0]: row for row in ref.STAFF_ROLES}
    roster = ref.staff_roster()
    zones = np.array(ref.ASSIGNMENT_ZONES, dtype=object)

    parts: list[dict[str, np.ndarray]] = []

    for ctx in contexts:
        n = cfg.scale.shifts_per_game

        role = pick(rng, roles, role_p, n)
        department = np.array([role_meta[r][1] for r in role], dtype=object)
        hourly_rate = np.array([role_meta[r][3] for r in role], dtype=float)
        start_offset_min = np.array([role_meta[r][4] for r in role], dtype=float)
        end_offset_min = np.array([role_meta[r][5] for r in role], dtype=float)

        # Index into the role's roster block rather than calling choice per row:
        # one vectorized draw instead of n generator calls, which at full scale
        # is the difference between seconds and minutes.
        block_size = np.array([roster[r].size for r in role], dtype=float)
        block_pick = (rng.random(n) * block_size).astype(np.int64)
        staff_id = np.array(
            [roster[r][p] for r, p in zip(role, block_pick, strict=True)], dtype=object
        )

        scheduled_start_s = ctx.first_pitch_s + (start_offset_min * MINUTE).astype(np.int64)
        scheduled_end_s = ctx.first_pitch_s + (end_offset_min * MINUTE).astype(np.int64)

        clock_in_s = scheduled_start_s + minutes_to_seconds(
            rng.normal(*CLOCK_IN_DRIFT_MIN, size=n)
        )
        holdover_min = ctx.delay_minutes * rng.uniform(*DELAY_HOLDOVER_SHARE, size=n)
        clock_out_s = scheduled_end_s + minutes_to_seconds(
            rng.normal(*CLOCK_OUT_DRIFT_MIN, size=n) + holdover_min
        )

        scheduled_hours = (scheduled_end_s - scheduled_start_s) / SECONDS_PER_HOUR
        actual_hours = (clock_out_s - clock_in_s) / SECONDS_PER_HOUR

        parts.append(
            {
                "shift_id": ids(f"SHF-{ctx.game_id}-", n, width=4),
                "game_id": np.full(n, ctx.game_id, dtype=object),
                "staff_id": staff_id,
                "role": role,
                "department": department,
                "assignment_zone": zones[rng.integers(0, zones.size, size=n)],
                "scheduled_start_ts": to_timestamps(scheduled_start_s),
                "scheduled_end_ts": to_timestamps(scheduled_end_s),
                "clock_in_ts": to_timestamps(clock_in_s),
                "clock_out_ts": to_timestamps(clock_out_s),
                "scheduled_hours": money(scheduled_hours),
                "actual_hours": money(actual_hours),
                "hourly_rate_usd": money(hourly_rate),
                "labor_cost_usd": money(actual_hours * hourly_rate),
                "is_overtime": actual_hours > ref.OVERTIME_HOURS,
            }
        )

    shifts = concat_columns(parts)
    shifts = shifts.sort_values(
        ["game_id", "scheduled_start_ts", "shift_id"], kind="stable"
    ).reset_index(drop=True)
    return _drop_staff_ids(cfg, shifts)


def _drop_staff_ids(cfg: SeedConfig, shifts: pd.DataFrame) -> pd.DataFrame:
    """Null the staff id on an exact count of rows.

    Drawn from a stream of its own so that retuning a POS anomaly count does not
    reshuffle which shifts lose their staff id. Without that separation, bumping
    ``late_txn_count`` by one would rewrite this file too, and a reviewer could
    not tell which change caused which diff.
    """
    count = cfg.anomalies.null_staff_id_rows(len(shifts))
    if not count:
        return shifts
    rows = cfg.rng("staffing_anomalies").choice(len(shifts), size=count, replace=False)
    shifts.loc[rows, "staff_id"] = None
    return shifts
