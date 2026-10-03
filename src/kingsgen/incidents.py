"""
Guest-safety and facilities incidents, filed per game.

Incident volume is Poisson with a mean lifted by heat and by crowd size, not
flat. That is the whole analytic content of the dataset: a day game in July costs
more in medical response than a night game in April, and a flat rate would make
the most actionable fact here invisible. Heat lift keys off ``temp_f``, which
lives on the games row, so the relationship is discoverable by a join rather than
asserted by a comment.

Response time is lognormal around a per-type median. ``LOST_CHILD`` gets four
minutes, ``EQUIPMENT_FAILURE`` twenty-six, and the right tail is long for both —
so a mean response time across all types is a number that describes no incident
anyone actually had. Severity and the ejection and transport rates are likewise
per type, because an altercation and a cracked seat back are not the same event
wearing different labels.

The weather-hold game carries
:attr:`~kingsgen.config.AnomalyPlan.rain_delay_incident_count` extra
``WEATHER_HOLD`` incidents, timestamped inside the hold. That is the only date
all season on which that type appears, which is what makes it worth having: it
ties the delay in ``games`` to the gap in the scan curve to a row a human
actually filed.

Narratives are deliberately bland and contain nothing resembling PII. Free text
in real operational systems routinely does, and that defect belongs to the
guest-services source in ``tools/generate_source_data.py``. Duplicating it here
would give the masking lab two places to fix and no single source of truth about
where unmasked text enters the platform.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from . import reference as ref
from .config import SeedConfig
from .games import GameContext
from .util import MINUTE, minutes_to_seconds, money, to_timestamps

# Attendance that corresponds to the configured per-game incident mean. Crowd
# lift is the ratio against this, so a sell-out produces proportionally more.
REFERENCE_ATTENDANCE = 24_000.0

# Heat lift starts here and climbs one third per ten degrees above it.
HEAT_LIFT_THRESHOLD_F = 92.0
HEAT_LIFT_PER_DEGREE = 1.0 / 30.0

RESPONSE_SIGMA = 0.45
RESPONSE_CLIP_MIN = (1.0, 180.0)

# Incidents can be filed from gates-open until well after the final out — the
# concourse clears slowly and a lot incident at the exit is still this game's.
POST_GAME_REPORTING_MIN = 45.0

# Section, concourse and lot location ids share one numbering range; the
# ``location_type`` column is what disambiguates them.
LOCATION_ID_RANGE = (101, 349)
FIELD_LOCATION_ID = "FIELD-01"


def build_incident_reports(cfg: SeedConfig, contexts: list[GameContext]) -> pd.DataFrame:
    """One row per filed incident, across the whole season."""
    rng = cfg.rng("incident_reports")
    plan = cfg.anomalies

    types = np.array(ref.values(ref.INCIDENT_TYPES, 0), dtype=object)
    type_p = ref.weights(ref.INCIDENT_TYPES, 1)
    severity = {row[0]: row[2] for row in ref.INCIDENT_TYPES}
    response_median = {row[0]: row[3] for row in ref.INCIDENT_TYPES}
    ejection_rate = {row[0]: row[4] for row in ref.INCIDENT_TYPES}
    transport_rate = {row[0]: row[5] for row in ref.INCIDENT_TYPES}

    location_types = np.array(ref.values(ref.INCIDENT_LOCATION_TYPES, 0), dtype=object)
    location_p = ref.weights(ref.INCIDENT_LOCATION_TYPES, 1)
    statuses = np.array(ref.values(ref.INCIDENT_STATUSES, 0), dtype=object)
    status_p = ref.weights(ref.INCIDENT_STATUSES, 1)

    roster = ref.staff_roster()
    responders = np.concatenate(
        [roster["SECURITY_GUARD"], roster["MEDICAL_EMT"], roster["USHER"]]
    )

    rows: list[dict] = []

    for ctx in contexts:
        n = _incident_count(rng, cfg, ctx)
        drawn_types = types[rng.choice(len(types), size=n, p=type_p)] if n else np.empty(0, object)
        window_end_min = (ctx.final_out_s - ctx.first_pitch_s) / MINUTE + POST_GAME_REPORTING_MIN
        offsets_min = (
            rng.uniform(-ref.GATES_OPEN_LEAD_MINUTES, window_end_min, size=n)
            if n
            else np.empty(0)
        )

        incident_types = list(drawn_types)
        offsets = list(offsets_min)

        if ctx.delay_minutes and ctx.delay_start_s is not None:
            # Spread across the hold rather than stacked at its start: the
            # lightning call, the tarp, and the all-clear are three separate
            # filings over the course of the stoppage.
            hold_start_min = (ctx.delay_start_s - ctx.first_pitch_s) / MINUTE
            incident_types += [ref.WEATHER_HOLD_TYPE] * plan.rain_delay_incident_count
            offsets += list(
                np.linspace(
                    hold_start_min + 2.0,
                    hold_start_min + ctx.delay_minutes - 2.0,
                    plan.rain_delay_incident_count,
                )
            )

        for k, (incident_type, offset_min) in enumerate(
            zip(incident_types, offsets, strict=True)
        ):
            is_hold = incident_type == ref.WEATHER_HOLD_TYPE
            response_min = float(
                np.clip(
                    rng.lognormal(np.log(response_median.get(incident_type, 12.0)), RESPONSE_SIGMA),
                    *RESPONSE_CLIP_MIN,
                )
            )
            reported_s = ctx.first_pitch_s + int(minutes_to_seconds(offset_min))
            templates = ref.INCIDENT_NARRATIVES[incident_type]
            rows.append(
                {
                    "incident_id": f"INC-{ctx.game_id}-{k:03d}",
                    "game_id": ctx.game_id,
                    "reported_ts": reported_s,
                    "resolved_ts": reported_s + int(minutes_to_seconds(response_min)),
                    "response_minutes": response_min,
                    "incident_type": str(incident_type),
                    "severity": "HIGH" if is_hold else severity[incident_type],
                    "location_type": (
                        "FIELD"
                        if is_hold
                        else str(location_types[rng.choice(len(location_types), p=location_p)])
                    ),
                    "location_id": (
                        FIELD_LOCATION_ID
                        if is_hold
                        else f"LOC-{int(rng.integers(*LOCATION_ID_RANGE)):03d}"
                    ),
                    "reported_by_staff_id": str(responders[rng.integers(0, responders.size)]),
                    "resulted_in_ejection": (
                        False if is_hold else bool(rng.random() < ejection_rate[incident_type])
                    ),
                    "medical_transport": (
                        False if is_hold else bool(rng.random() < transport_rate[incident_type])
                    ),
                    "status": (
                        "RESOLVED"
                        if is_hold
                        else str(statuses[rng.choice(len(statuses), p=status_p)])
                    ),
                    "narrative": str(templates[int(rng.integers(0, len(templates)))]),
                }
            )

    incidents = pd.DataFrame(rows)
    incidents["reported_ts"] = to_timestamps(incidents["reported_ts"].to_numpy())
    incidents["resolved_ts"] = to_timestamps(incidents["resolved_ts"].to_numpy())
    incidents["response_minutes"] = money(incidents["response_minutes"].to_numpy())
    return incidents.sort_values(
        ["game_id", "reported_ts", "incident_id"], kind="stable"
    ).reset_index(drop=True)


def _incident_count(rng: np.random.Generator, cfg: SeedConfig, ctx: GameContext) -> int:
    """Poisson draw lifted by crowd size and by heat."""
    heat_lift = 1.0 + max(0.0, ctx.temp_f - HEAT_LIFT_THRESHOLD_F) * HEAT_LIFT_PER_DEGREE
    crowd_lift = ctx.turnstile_attendance / REFERENCE_ATTENDANCE
    return int(rng.poisson(cfg.scale.incidents_per_game_mean * heat_lift * crowd_lift))
