"""
Generator configuration: scale, seeded anomalies, random streams.

Three ideas carry this module.

**Scale is a volume knob, never a schedule knob.** Every profile generates all
81 home dates. A "small" season is a *sampled* season — the same games, the same
anomalies, fewer rows per game — so a test written against ``small`` is testing
the same world a ``full`` run produces. Profiles that also shrink the schedule
make the small fixture a different dataset wearing the same name.

**Anomalies are counts, not rates.** ``duplicate_txn_count = 80`` produces
exactly 80 duplicate transaction ids. A rate would produce "about 80", and a
test asserting "about" either tolerates a real regression or fails on a
different numpy version. Where the task specifies a rate — null staff ids on
roughly 2% of shifts — the rate is converted to an exact row count once, up
front, and exactly that many rows are chosen without replacement.

**Random streams are named and independent.** Each dataset draws from its own
``Generator`` seeded from ``[seed, stream_index]``. The alternative, one shared
generator threaded through every function, means adding a single draw to the
games builder silently changes every downstream dataset — which turns "I added a
column" into "the entire seed artifact changed" and makes review impossible.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import numpy as np


class GeneratorConfigError(ValueError):
    """Raised when a requested configuration cannot produce a valid season."""


# Named random streams, in a fixed order. Appending is safe; reordering or
# removing an entry changes the output of every stream after it, so don't.
STREAMS: tuple[str, ...] = (
    "games",
    "ticket_scans",
    "concession_transactions",
    "staffing_shifts",
    "parking_sessions",
    "incident_reports",
    # POS defects: late transactions, duplicate ids, the offline-stand backfill.
    "anomalies",
    # Null staff ids. A separate stream so that changing the number of late
    # transactions does not move which shifts lose their staff id — the property
    # that lets one anomaly count be retuned without regenerating the other
    # dataset's expectations.
    "staffing_anomalies",
)


def stream_rng(seed: int, stream: str) -> np.random.Generator:
    """A generator for one named stream, independent of every other stream."""
    try:
        index = STREAMS.index(stream)
    except ValueError:
        raise GeneratorConfigError(
            f"unknown random stream '{stream}'. Known: {', '.join(STREAMS)}"
        ) from None
    return np.random.default_rng([seed, index])


@dataclass(frozen=True)
class ScaleProfile:
    """Per-game row volumes.

    Fact volumes are expressed per 100 attending fans rather than as flat
    per-game counts, so a sell-out Saturday genuinely produces more concession
    transactions than a Tuesday in August. Row counts therefore move with
    attendance, which is the property that makes per-cap metrics computed from
    this data mean anything.
    """

    name: str
    # Fraction of turnstile attendance emitted as scan rows. Below 1.0 this is a
    # sample of the gate stream, not a loss of it: the arrival curve, the gate
    # mix, and the rain-delay split all survive sampling.
    scan_rate: float
    txns_per_100_fans: float
    parking_per_100_fans: float
    shifts_per_game: int
    incidents_per_game_mean: float
    n_games: int = 81

    def __post_init__(self) -> None:
        if self.n_games < 1:
            raise GeneratorConfigError(f"profile '{self.name}': n_games must be positive")
        if not 0 < self.scan_rate <= 1.0:
            raise GeneratorConfigError(f"profile '{self.name}': scan_rate must be in (0, 1]")
        # Below ~10 shifts a game, the rarer roles round away to zero and the
        # department breakdown stops containing a department.
        if self.shifts_per_game < 10:
            raise GeneratorConfigError(f"profile '{self.name}': shifts_per_game must be >= 10")


SCALE_PROFILES: dict[str, ScaleProfile] = {
    # The committed fixture. Sized so that one season as both CSV and Parquet is
    # a few MB of version control rather than tens, while every planted anomaly
    # still lands at a count large enough to assert on.
    "small": ScaleProfile(
        name="small",
        scan_rate=0.006,
        txns_per_100_fans=0.8,
        parking_per_100_fans=0.3,
        shifts_per_game=60,
        incidents_per_game_mean=2.0,
    ),
    "medium": ScaleProfile(
        name="medium",
        scan_rate=0.10,
        txns_per_100_fans=8.0,
        parking_per_100_fans=5.0,
        shifts_per_game=450,
        incidents_per_game_mean=6.0,
    ),
    # One row per fan through the gate. Hundreds of MB; for load testing, not
    # for version control.
    "full": ScaleProfile(
        name="full",
        scan_rate=1.0,
        txns_per_100_fans=62.0,
        parking_per_100_fans=34.0,
        shifts_per_game=1_150,
        incidents_per_game_mean=6.0,
    ),
}


@dataclass(frozen=True)
class AnomalyPlan:
    """The defects this fixture exists to carry.

    Every field here is asserted by tests/test_generator.py. Changing a number
    should break a test and require regenerating data/seed/ — that coupling is
    the point. A fixture whose planted defects can drift without anyone noticing
    is not a fixture, it is a sample.

    Note what is *not* here: a flag column marking the bad rows. The pipeline has
    to find these the same way it would find them in production — by comparing an
    event timestamp against a game start, by grouping on a transaction id. A
    generator that labels its own defects tests the label, not the detector.
    """

    # Concession transactions whose txn_ts falls before their game's gates-open
    # time while arriving hours after the final out. Terminal clock skew plus a
    # delayed upload: the event time is wrong and the arrival time is late, and
    # a watermark tuned on arrival time will not save you.
    late_txn_count: int = 120
    # Hours before gates-open that a skewed terminal stamps its transactions.
    late_txn_skew_hours: tuple[float, float] = (4.0, 30.0)

    # Baskets re-submitted verbatim by a POS terminal that did not see the first
    # acknowledgement. Same txn_id, same amounts, later arrival.
    duplicate_txn_count: int = 80

    # One stand loses its network mid-game, keeps ringing sales locally, and
    # bulk-uploads after the game. Index is into the schedule, 0-based.
    offline_stand_game_index: int = 37
    offline_stand_id: str = "ST-204"
    offline_window_start_offset_min: int = 40
    offline_window_minutes: int = 75
    # Sized against what the stand would have rung in the window at the
    # committed ``small`` scale, so the held batch reads as a plausible night's
    # trade rather than as an obviously synthetic spike. Note that the count is
    # absolute: at a larger scale profile the same batch is a smaller share of
    # the stand's night. That is the price of an exactly assertable count, and
    # it is worth paying.
    offline_backfill_count: int = 24
    # Minutes after the final out that the held batch finally lands. All of it
    # arrives at one instant, which is what a bulk replay looks like.
    offline_backfill_upload_delay_min: int = 70

    # Shifts with no staff id: an unfilled position, or a badge nobody scanned.
    # Expressed as a rate because the task specifies one; resolved to an exact
    # count by :meth:`null_staff_id_rows`.
    null_staff_id_rate: float = 0.02

    # A weather hold that stops arrivals dead and restarts them in a second
    # burst, leaving a hole in the middle of the scan curve.
    rain_delay_game_index: int = 52
    rain_delay_minutes: int = 78
    # Negative: the hold starts 20 minutes before the scheduled first pitch, so
    # it severs the main arrival burst rather than trimming its tail.
    rain_delay_start_offset_min: int = -20
    # Extra incidents filed on the delay game, all of type WEATHER_HOLD.
    rain_delay_incident_count: int = 3

    def __post_init__(self) -> None:
        for name in ("late_txn_count", "duplicate_txn_count", "offline_backfill_count"):
            if getattr(self, name) < 0:
                raise GeneratorConfigError(f"{name} cannot be negative")
        if not 0 <= self.null_staff_id_rate < 1:
            raise GeneratorConfigError("null_staff_id_rate must be in [0, 1)")
        if self.rain_delay_minutes <= 0:
            raise GeneratorConfigError("rain_delay_minutes must be positive")
        if self.offline_window_minutes <= 0:
            raise GeneratorConfigError("offline_window_minutes must be positive")

    def null_staff_id_rows(self, n_shifts: int) -> int:
        """Exact number of shifts to null out for a season of ``n_shifts`` rows."""
        return int(round(self.null_staff_id_rate * n_shifts))


@dataclass(frozen=True)
class SeedConfig:
    """Everything needed to reproduce a season byte for byte."""

    seed: int = 20270405
    scale: ScaleProfile = field(default_factory=lambda: SCALE_PROFILES["small"])
    anomalies: AnomalyPlan = field(default_factory=AnomalyPlan)

    def __post_init__(self) -> None:
        n = self.scale.n_games
        for name in ("offline_stand_game_index", "rain_delay_game_index"):
            index = getattr(self.anomalies, name)
            if not 0 <= index < n:
                raise GeneratorConfigError(
                    f"anomalies.{name}={index} is outside a {n}-game schedule"
                )
        if self.anomalies.offline_stand_game_index == self.anomalies.rain_delay_game_index:
            # Both anomalies rewrite timestamps on the same game date. Keeping
            # them apart means each test failure names one cause.
            raise GeneratorConfigError(
                "offline_stand_game_index and rain_delay_game_index must differ"
            )

    def rng(self, stream: str) -> np.random.Generator:
        return stream_rng(self.seed, stream)


def resolve_profile(name: str) -> ScaleProfile:
    try:
        return SCALE_PROFILES[name]
    except KeyError:
        known = ", ".join(sorted(SCALE_PROFILES))
        raise GeneratorConfigError(f"unknown scale '{name}'. Known: {known}") from None


# Default output location for the committed fixture, relative to the repo root.
DEFAULT_SEED_DIR = Path("data/seed")
