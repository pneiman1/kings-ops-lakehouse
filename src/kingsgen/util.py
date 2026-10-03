"""
Numeric and time helpers shared by the dataset builders.

Two conventions in here are load-bearing for the whole generator.

**Time is integer epoch seconds until the last moment.** Every builder does its
arithmetic on ``int64`` second counts and converts to ``datetime64[us]`` only
when a column is assembled. Floating-point minute offsets added to a pandas
``Timestamp`` land on microsecond values that survive Parquet and get truncated
by CSV, so the two serializations of the "same" dataset stop agreeing. Seconds in,
seconds out, no sub-second component anywhere.

**Naive timestamps are ballpark wall clock, and are converted as if UTC.** No
timezone is attached. The alternative — real ``America/Los_Angeles`` instants —
makes the generated season depend on the tz database version installed on the
machine that ran it, which is a strange thing for a byte-identical fixture to
depend on. Wall clock is also what the source systems being imitated actually
emit.
"""

from __future__ import annotations

from datetime import datetime, timezone

import numpy as np
import pandas as pd

EPOCH = np.datetime64("1970-01-01T00:00:00", "s")

MINUTE = 60
HOUR = 3600
DAY = 86_400


def epoch_seconds(dt: datetime) -> int:
    """Seconds for a naive wall-clock ``datetime``, read as if it were UTC."""
    if dt.tzinfo is not None:
        raise ValueError("expected a naive wall-clock datetime")
    return int(dt.replace(tzinfo=timezone.utc).timestamp())


def to_timestamps(seconds) -> np.ndarray:
    """``int64`` epoch seconds to a ``datetime64[us]`` array."""
    secs = np.asarray(seconds, dtype=np.int64)
    return (EPOCH + secs.astype("timedelta64[s]")).astype("datetime64[us]")


def minutes_to_seconds(minutes) -> np.ndarray:
    """Round minute offsets to whole seconds.

    ``rint`` rather than ``astype(int)`` so that a -29.5 minute offset rounds to
    the nearest second instead of truncating toward zero, which would bias every
    pre-first-pitch offset later and every post-first-pitch offset earlier.
    """
    return np.rint(np.asarray(minutes, dtype=float) * MINUTE).astype(np.int64)


def pick(rng: np.random.Generator, options, weights: np.ndarray, size: int) -> np.ndarray:
    """Weighted draw of ``size`` values from ``options``.

    Returns an object array rather than indices because every call site wants the
    values. Callers needing the index draw it themselves with ``rng.choice``.
    """
    values = np.asarray(options, dtype=object)
    idx = rng.choice(len(values), size=size, p=weights)
    return values[idx]


def money(values) -> np.ndarray:
    """Round to cents.

    Every float column in the output is rounded to two decimals so that one CSV
    float format (``%.2f``) is lossless for all of them, which is what keeps the
    CSV and Parquet copies of a dataset numerically identical.
    """
    return np.round(np.asarray(values, dtype=float), 2)


def concat_columns(parts: list[dict[str, np.ndarray]]) -> pd.DataFrame:
    """Concatenate per-game column arrays into one frame.

    Builders accumulate a dict of arrays per game and hand the list here rather
    than constructing 81 small DataFrames and concatenating them: pandas block
    management for the per-game frames costs more than every numpy draw in the
    season put together. Column order comes from the first part, so it is a
    property of one dict literal in the builder rather than something ``concat``
    negotiates.
    """
    if not parts:
        raise ValueError("no column parts to concatenate")
    return pd.DataFrame(
        {name: np.concatenate([part[name] for part in parts]) for name in parts[0]}
    )


def ids(prefix: str, count: int, width: int = 6) -> np.ndarray:
    """``prefix`` followed by zero-padded 0..count-1, vectorized.

    The obvious list comprehension of f-strings is the single slowest line in a
    full-scale run — millions of small format calls. ``np.char`` does the same
    work on the whole column at once.
    """
    suffix = np.char.zfill(np.arange(count).astype(f"U{width + 1}"), width)
    return np.char.add(prefix, suffix)


def choose_exactly(rng: np.random.Generator, population: np.ndarray, count: int) -> np.ndarray:
    """``count`` distinct positions from ``population``, as a sorted array.

    Raises rather than silently truncating when the population is too small: an
    anomaly plan that asks for 240 late transactions out of 100 candidates is a
    misconfiguration, and a fixture that quietly plants 100 of them would make
    every downstream count assertion a lie.
    """
    if count > population.size:
        raise ValueError(
            f"cannot choose {count} distinct rows from a population of {population.size}"
        )
    chosen = rng.choice(population, size=count, replace=False)
    chosen.sort()
    return chosen
