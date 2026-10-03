"""
The 81-date home schedule, and the per-game facts every other dataset hangs off.

``games`` is the dimension in this fixture. It is built first, written first, and
read by every fact builder through :class:`GameContext` — so there is exactly one
place that decides when first pitch was and how many people came through the
turnstiles. Fact builders that re-derived those numbers would drift from the
dimension, and "every referenced game id exists" would be the only referential
property left worth testing.

Two modelling choices are worth defending.

**Home dates come in homestands, and homestands come in series.** A schedule of
81 dates drawn independently from the calendar would put a Tuesday between two
road trips and give the same opponent two visits a month apart. Here a homestand
of 3, 4, 6 or 7 dates is split into series of 3 or 4 against one opponent, and
road trips separate them. That matters downstream: attendance autocorrelates
within a series, which is the thing a naive per-game model gets wrong.

**Promotions are masked by weekday before the draw.** See ``PROMO_WEEKDAYS`` in
:mod:`kingsgen.reference`.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

from . import reference as ref
from .config import GeneratorConfigError, SeedConfig
from .util import HOUR, MINUTE, epoch_seconds, money, to_timestamps

# Homestand lengths and their shares. 6 and 7 are two series on one trip home.
HOMESTAND_SIZES: tuple[int, ...] = (3, 4, 6, 7)
HOMESTAND_SHARES: tuple[float, ...] = (0.22, 0.30, 0.26, 0.22)

ROAD_TRIP_DAYS: tuple[int, ...] = (3, 4, 5, 6, 7)
ROAD_TRIP_SHARES: tuple[float, ...] = (0.18, 0.24, 0.26, 0.20, 0.12)

# Probability a date is a day game, by weekday (Monday=0). Sunday afternoons are
# the norm; a weekday matinee is a getaway day.
DAY_GAME_PROB: tuple[float, ...] = (0.06, 0.06, 0.06, 0.06, 0.08, 0.30, 0.72)

# Minutes past midnight for first pitch.
DAY_GAME_FIRST_PITCH_MIN = 13 * 60 + 5
NIGHT_GAME_FIRST_PITCH_MIN = 19 * 60 + 5
SUNDAY_NIGHT_FIRST_PITCH_MIN = 18 * 60 + 5

# Mean high by month for the Mojave. Night games run cooler, day games hotter.
# October is present because SEASON_LAST_DATE permits an early-October finish:
# a schedule that happens to run two days long should not die on a KeyError.
MONTH_TEMP_F: dict[int, float] = {
    4: 79.0, 5: 89.0, 6: 99.0, 7: 104.0, 8: 102.0, 9: 92.0, 10: 82.0,
}
DAY_GAME_TEMP_DELTA = 6.0
NIGHT_GAME_TEMP_DELTA = -8.0

# Share of the house an expansion club in its first season actually sells, before
# opponent, weekday, promotion and weather move it.
BASE_LOAD_FACTOR = 0.70
# Inaugural-season novelty, gone by this much come late September. Separating
# this from opponent draw is the whole reason the opponent factor is a column.
NOVELTY_DECAY = 0.15
# Day games sell a little worse in a market whose weekday afternoons belong to
# the tourist cohort rather than the local one.
DAY_GAME_ATTENDANCE_FACTOR = 0.95
MIN_TICKETS_SOLD = 7_000

# Fraction of sold tickets that actually walk through a turnstile. Every fact
# volume scales off turnstile attendance, not tickets sold, because a no-show
# buys no beer.
SHOW_RATE_RANGE = (0.86, 0.96)

GAME_DURATION_MEAN_MIN = 182.0
GAME_DURATION_SD_MIN = 20.0
GAME_DURATION_CLIP_MIN = (144, 268)

# Latest acceptable final home date. A schedule that runs past this means the
# homestand/road-trip shares no longer fit a season, which should fail loudly
# rather than quietly produce October baseball in a regular-season fixture.
SEASON_LAST_DATE = datetime(ref.SEASON_YEAR, 10, 3)

GAME_ID_PREFIX = "LVK"


@dataclass(frozen=True)
class GameContext:
    """One game, in the form the fact builders need it.

    Timestamps are epoch seconds rather than ``Timestamp`` objects: the builders
    do minute arithmetic on them a few hundred thousand rows at a time, and
    integer seconds keep every derived event timestamp on a whole second.
    """

    index: int
    game_id: str
    gates_open_s: int
    first_pitch_s: int
    actual_first_pitch_s: int
    final_out_s: int
    turnstile_attendance: int
    tickets_sold: int
    promo_code: str
    weather_condition: str
    # Carried rather than re-derived. The incident builder scales volume by heat,
    # and reconstructing the temperature from the date would be a second place
    # that has to agree with the schedule about what the weather was.
    temp_f: float
    is_day_game: bool
    delay_minutes: int
    delay_start_s: int | None

    @property
    def menu_discount_active(self) -> bool:
        return self.promo_code in ref.MENU_DISCOUNT_PROMOS


def _split_into_series(size: int) -> list[int]:
    """Split a homestand into series of 3 or 4 dates."""
    out: list[int] = []
    remaining = size
    while remaining > 0:
        take = 4 if remaining % 3 == 1 and remaining >= 4 else min(3, remaining)
        out.append(take)
        remaining -= take
    return out


def _home_dates(rng: np.random.Generator, n_games: int) -> tuple[list[datetime], list[int]]:
    """Home dates in calendar order, plus the series length each date belongs to."""
    dates: list[datetime] = []
    series_lengths: list[int] = []
    cursor = ref.OPENING_DAY
    homestand_p = np.array(HOMESTAND_SHARES)
    road_p = np.array(ROAD_TRIP_SHARES)

    while len(dates) < n_games:
        size = int(rng.choice(HOMESTAND_SIZES, p=homestand_p))
        size = min(size, n_games - len(dates))
        series_lengths.extend(_split_into_series(size))
        for offset in range(size):
            dates.append(cursor + timedelta(days=offset))
        road = int(rng.choice(ROAD_TRIP_DAYS, p=road_p))
        cursor += timedelta(days=size + road)

    if dates[-1] > SEASON_LAST_DATE:
        raise GeneratorConfigError(
            f"schedule ran to {dates[-1].date()}, past {SEASON_LAST_DATE.date()}; "
            "homestand and road-trip shares no longer fit a season"
        )
    return dates, series_lengths


def _assign_opponents(rng: np.random.Generator, series_lengths: list[int]) -> list[str]:
    """One opponent per series, no team visiting twice in a row.

    Drawing per series from the draw-factor weights would let one opponent visit
    five times and another twice. A shuffled deck of whole-league rotations keeps
    visits within one of each other, which is what a balanced schedule does.
    """
    names = ref.values(ref.OPPONENTS, 0)
    n_series = len(series_lengths)
    rotations = n_series // len(names) + 1
    deck = np.array(names * rotations, dtype=object)
    deck = rng.permutation(deck)[:n_series]

    # Swap a repeat forward rather than redrawing, so the visit balance the deck
    # guarantees survives the fixup.
    for i in range(1, len(deck)):
        if deck[i] == deck[i - 1]:
            for j in range(i + 1, len(deck)):
                if deck[j] != deck[i - 1] and (j + 1 >= len(deck) or deck[j + 1] != deck[i]):
                    deck[i], deck[j] = deck[j], deck[i]
                    break

    opponents: list[str] = []
    for opponent, length in zip(deck, series_lengths, strict=True):
        opponents.extend([opponent] * length)
    return opponents


def _draw_promotions(rng: np.random.Generator, weekdays: np.ndarray) -> np.ndarray:
    """Promotion per game, with each game's weekday-ineligible promos zeroed."""
    codes = np.array(ref.values(ref.PROMOTIONS, 0), dtype=object)
    base = ref.weights(ref.PROMOTIONS, 1)
    eligible = np.ones((len(codes), 7), dtype=bool)
    for position, code in enumerate(codes):
        allowed = ref.PROMO_WEEKDAYS.get(code)
        if allowed is not None:
            eligible[position] = [day in allowed for day in range(7)]

    out = np.empty(weekdays.size, dtype=object)
    for i, weekday in enumerate(weekdays):
        p = base * eligible[:, weekday]
        out[i] = codes[rng.choice(len(codes), p=p / p.sum())]
    return out


def build_games(cfg: SeedConfig) -> pd.DataFrame:
    """The home schedule with attendance, weather, opponent and promotion."""
    rng = cfg.rng("games")
    n = cfg.scale.n_games
    plan = cfg.anomalies

    dates, series_lengths = _home_dates(rng, n)
    opponents = _assign_opponents(rng, series_lengths)
    weekdays = np.array([d.weekday() for d in dates])

    is_day_game = rng.random(n) < np.array(DAY_GAME_PROB)[weekdays]
    first_pitch_min = np.where(
        is_day_game,
        DAY_GAME_FIRST_PITCH_MIN,
        np.where(weekdays == 6, SUNDAY_NIGHT_FIRST_PITCH_MIN, NIGHT_GAME_FIRST_PITCH_MIN),
    )

    promo_codes = _draw_promotions(rng, weekdays)

    weather_codes = np.array(ref.values(ref.WEATHER_CONDITIONS, 0), dtype=object)
    weather_idx = rng.choice(
        len(weather_codes), size=n, p=ref.weights(ref.WEATHER_CONDITIONS, 1)
    )
    # The weather-hold game gets rain by construction. A delay on a clear night
    # would make the condition column useless for explaining the delay.
    weather_idx[plan.rain_delay_game_index] = weather_codes.tolist().index("RAIN")
    weather_condition = weather_codes[weather_idx]
    weather_multiplier = np.array([row[2] for row in ref.WEATHER_CONDITIONS])[weather_idx]

    months = np.array([d.month for d in dates])
    month_temp = np.array([MONTH_TEMP_F[m] for m in months])
    temp_f = (
        month_temp
        + np.where(is_day_game, DAY_GAME_TEMP_DELTA, NIGHT_GAME_TEMP_DELTA)
        + rng.normal(0.0, 4.5, size=n)
    )
    wind_mph = np.clip(rng.normal(8.0, 3.5, size=n), 0.0, 28.0)
    wind_mph = np.where(weather_condition == "WINDY", wind_mph + 12.0, wind_mph)
    precip_in = np.where(
        weather_condition == "RAIN", rng.uniform(0.05, 0.9, size=n), 0.0
    )

    draw_by_opponent = dict(ref.OPPONENTS)
    draw_factor = np.array([draw_by_opponent[o] for o in opponents])
    lift_by_promo = {row[0]: row[2] for row in ref.PROMOTIONS}
    promo_multiplier = np.array([lift_by_promo[c] for c in promo_codes])
    novelty = 1.0 - NOVELTY_DECAY * (np.arange(n) / max(n - 1, 1))

    tickets_sold = (
        ref.HOUSE_CAPACITY
        * BASE_LOAD_FACTOR
        * novelty
        * draw_factor
        * np.array(ref.DAY_OF_WEEK_FACTOR)[weekdays]
        * promo_multiplier
        * weather_multiplier
        * np.where(is_day_game, DAY_GAME_ATTENDANCE_FACTOR, 1.0)
        * rng.lognormal(0.0, 0.07, size=n)
    )
    tickets_sold = np.clip(
        np.rint(tickets_sold), MIN_TICKETS_SOLD, ref.HOUSE_CAPACITY
    ).astype(np.int64)
    turnstile = np.rint(tickets_sold * rng.uniform(*SHOW_RATE_RANGE, size=n)).astype(np.int64)

    duration_min = np.clip(
        np.rint(rng.normal(GAME_DURATION_MEAN_MIN, GAME_DURATION_SD_MIN, size=n)),
        *GAME_DURATION_CLIP_MIN,
    ).astype(np.int64)

    midnight_s = np.array([epoch_seconds(d) for d in dates], dtype=np.int64)
    first_pitch_s = midnight_s + first_pitch_min.astype(np.int64) * MINUTE
    gates_open_s = first_pitch_s - ref.GATES_OPEN_LEAD_MINUTES * MINUTE

    delay_minutes = np.zeros(n, dtype=np.int64)
    delay_minutes[plan.rain_delay_game_index] = plan.rain_delay_minutes
    delay_start_s = first_pitch_s + plan.rain_delay_start_offset_min * MINUTE
    # A hold that starts before first pitch pushes it; one that starts after is a
    # mid-game stoppage and leaves the scheduled start where it was.
    resume_s = delay_start_s + delay_minutes * MINUTE
    actual_first_pitch_s = np.where(delay_minutes > 0, np.maximum(first_pitch_s, resume_s),
                                    first_pitch_s)
    final_out_s = actual_first_pitch_s + duration_min * MINUTE

    games = pd.DataFrame(
        {
            "game_id": [f"{GAME_ID_PREFIX}{ref.SEASON_YEAR}-H{i + 1:02d}" for i in range(n)],
            "season": np.full(n, ref.SEASON_YEAR, dtype=np.int64),
            "game_seq": np.arange(1, n + 1, dtype=np.int64),
            "game_date": [d.strftime("%Y-%m-%d") for d in dates],
            "day_of_week": [d.strftime("%a").upper() for d in dates],
            "is_day_game": is_day_game,
            "opponent": opponents,
            "opponent_draw_factor": money(draw_factor),
            "promo_code": promo_codes.astype(str),
            "promo_flag": promo_codes != "NONE",
            "weather_condition": weather_condition.astype(str),
            "temp_f": np.round(temp_f, 1),
            "wind_mph": np.round(wind_mph, 1),
            "precip_in": money(precip_in),
            "gates_open_ts": to_timestamps(gates_open_s),
            "scheduled_first_pitch_ts": to_timestamps(first_pitch_s),
            "actual_first_pitch_ts": to_timestamps(actual_first_pitch_s),
            "final_out_ts": to_timestamps(final_out_s),
            "delay_minutes": delay_minutes,
            "game_duration_minutes": duration_min,
            "tickets_sold": tickets_sold,
            "turnstile_attendance": turnstile,
        }
    )
    return games


def _seconds(timestamp: pd.Timestamp) -> int:
    """Epoch seconds from a naive ``Timestamp``.

    Via ``.value`` rather than ``.timestamp()``: the latter's treatment of naive
    timestamps is a detail of pandas rather than something this generator should
    be betting its clock on.
    """
    return int(timestamp.value // 1_000_000_000)


def game_contexts(games: pd.DataFrame, cfg: SeedConfig) -> list[GameContext]:
    """Per-game scalars for the fact builders, in schedule order."""
    plan = cfg.anomalies
    contexts: list[GameContext] = []
    for i, row in enumerate(games.itertuples(index=False)):
        delay = int(row.delay_minutes)
        first_pitch_s = _seconds(row.scheduled_first_pitch_ts)
        contexts.append(
            GameContext(
                index=i,
                game_id=str(row.game_id),
                gates_open_s=_seconds(row.gates_open_ts),
                first_pitch_s=first_pitch_s,
                actual_first_pitch_s=_seconds(row.actual_first_pitch_ts),
                final_out_s=_seconds(row.final_out_ts),
                turnstile_attendance=int(row.turnstile_attendance),
                tickets_sold=int(row.tickets_sold),
                promo_code=str(row.promo_code),
                weather_condition=str(row.weather_condition),
                temp_f=float(row.temp_f),
                is_day_game=bool(row.is_day_game),
                delay_minutes=delay,
                delay_start_s=(
                    first_pitch_s + plan.rain_delay_start_offset_min * MINUTE if delay else None
                ),
            )
        )
    return contexts


def season_bounds(contexts: list[GameContext]) -> tuple[int, int]:
    """First gates-open and last ingest-plausible second of the season."""
    return contexts[0].gates_open_s, contexts[-1].final_out_s + 24 * HOUR
