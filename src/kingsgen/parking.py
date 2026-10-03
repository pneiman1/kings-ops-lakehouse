"""
Parking lot sessions: one row per vehicle, entry to exit.

``amount_usd`` is zero for season-plan holders and for the rideshare zone, even
though the space was occupied for the whole game. That is not a defect, it is the
distinction between revenue and utilization — and it is the trap in this dataset.
Dividing total parking revenue by session count gives an answer that is wrong by
the season-plan share and looks entirely plausible. Keeping ``rate_plan`` on the
row is what makes the correct calculation possible at all.

Entry and exit are shaped differently on purpose. Arrivals spread over nearly
three hours; departures cluster hard in the twenty minutes after the final out,
because everyone leaves at once. Lot staffing is sized for egress, not ingress,
and a model built on mean dwell time cannot see that.

Exit is anchored to the final out rather than to entry: the lot empties when the
game ends regardless of when each car arrived. On the weather-hold game the final
out is later by the length of the hold, so dwell times on that date are longer
across the board — an effect that comes free from anchoring correctly and would
have to be faked otherwise.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from . import reference as ref
from .config import SeedConfig
from .games import GameContext
from .util import MINUTE, concat_columns, ids, minutes_to_seconds, money, pick, to_timestamps

ENTRY_OFFSET_MIN = (-70.0, 28.0)
EARLIEST_ENTRY_MIN = -180.0
LATEST_ENTRY_MIN = 40.0

# Departure after the final out: gamma, so most of the lot is gone inside half an
# hour and a thin tail stays for an hour or more.
EXIT_DELAY_SHAPE = 2.0
EXIT_DELAY_SCALE_MIN = 11.0
MAX_EXIT_DELAY_MIN = 240.0
# Nobody parks and leaves inside this; a shorter stay is a drop-off, not a park.
MIN_DWELL_MIN = 25

OVERSIZE_SURCHARGE_USD = 15.0


def build_parking_sessions(cfg: SeedConfig, contexts: list[GameContext]) -> pd.DataFrame:
    """One row per parking session, for every game in the season."""
    rng = cfg.rng("parking_sessions")

    lots = np.array(ref.values(ref.PARKING_LOTS, 0), dtype=object)
    lot_p = ref.weights(ref.PARKING_LOTS, 4)
    lot_rate = {row[0]: row[3] for row in ref.PARKING_LOTS}

    plans = np.array(ref.values(ref.PARKING_RATE_PLANS, 0), dtype=object)
    plan_p = ref.weights(ref.PARKING_RATE_PLANS, 1)
    plan_multiplier = {row[0]: row[2] for row in ref.PARKING_RATE_PLANS}

    vehicles = np.array(ref.values(ref.VEHICLE_TYPES, 0), dtype=object)
    vehicle_p = ref.weights(ref.VEHICLE_TYPES, 1)

    methods = np.array(ref.values(ref.PARKING_PAYMENT_METHODS, 0), dtype=object)
    method_p = ref.weights(ref.PARKING_PAYMENT_METHODS, 1)

    attendants = ref.staff_roster()["PARKING_ATTENDANT"]

    parts: list[dict[str, np.ndarray]] = []

    for ctx in contexts:
        n = max(
            1, int(round(ctx.turnstile_attendance * cfg.scale.parking_per_100_fans / 100.0))
        )

        entry_min = np.clip(
            rng.normal(*ENTRY_OFFSET_MIN, size=n), EARLIEST_ENTRY_MIN, LATEST_ENTRY_MIN
        )
        entry_s = ctx.first_pitch_s + minutes_to_seconds(entry_min)

        exit_delay_min = np.clip(
            rng.gamma(EXIT_DELAY_SHAPE, EXIT_DELAY_SCALE_MIN, size=n), 1.0, MAX_EXIT_DELAY_MIN
        )
        exit_s = ctx.final_out_s + minutes_to_seconds(exit_delay_min)
        # A car that arrived late still occupies its space for a minimum stay.
        exit_s = np.maximum(exit_s, entry_s + MIN_DWELL_MIN * MINUTE)

        lot_id = pick(rng, lots, lot_p, n)
        vehicle_type = pick(rng, vehicles, vehicle_p, n)
        rate_plan = pick(rng, plans, plan_p, n)

        # Lot, plan and vehicle have to agree or the rate is nonsense: a rideshare
        # drop-off is never a $45 premier-lot park, and the rideshare zone has no
        # other plan available.
        rate_plan = np.where(lot_id == "RS-1", "RIDESHARE_ZONE", rate_plan)
        rate_plan = np.where(
            (vehicle_type == "RIDESHARE") & (lot_id != "RS-1"), "DRIVE_UP", rate_plan
        )

        base_rate = np.array([lot_rate[lot] for lot in lot_id], dtype=float)
        multiplier = np.array([plan_multiplier[p] for p in rate_plan], dtype=float)
        surcharge = np.where(vehicle_type == "OVERSIZE", OVERSIZE_SURCHARGE_USD, 0.0)
        amount = money((base_rate + surcharge) * multiplier)

        payment_method = pick(rng, methods, method_p, n)
        # Nothing was collected, so nothing was tendered. A CARD payment of $0.00
        # would be a row that fails reconciliation against the processor.
        payment_method = np.where(amount == 0.0, "COMP", payment_method)

        parts.append(
            {
                "session_id": ids(f"PKS-{ctx.game_id}-", n),
                "game_id": np.full(n, ctx.game_id, dtype=object),
                "lot_id": lot_id,
                "entry_ts": to_timestamps(entry_s),
                "exit_ts": to_timestamps(exit_s),
                "dwell_minutes": (exit_s - entry_s) // MINUTE,
                "vehicle_type": vehicle_type,
                "rate_plan": rate_plan,
                "payment_method": payment_method,
                "amount_usd": amount,
                "attendant_staff_id": attendants[rng.integers(0, attendants.size, size=n)],
            }
        )

    sessions = concat_columns(parts)
    return sessions.sort_values(
        ["game_id", "entry_ts", "session_id"], kind="stable"
    ).reset_index(drop=True)
