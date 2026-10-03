"""
Concession transactions, and three of the five planted defects.

Grain is one row per completed basket, keyed by ``txn_id``. That choice is what
lets "duplicate transaction ids from a POS retry" be expressed as a duplicated
primary key. At line-item grain a repeated ``txn_id`` is *correct* — it is the
one-to-many fan-out to the items in the basket — so the defect would be
indistinguishable from the normal shape of the table, and a test for it would be
testing nothing.

``txn_ts`` is terminal event time, ``ingested_ts`` is warehouse arrival time, and
the relationship between them is where the interesting failures live:

==========================  =============================  ======================
population                  ``txn_ts``                     ``ingested_ts``
==========================  =============================  ======================
normal                      during the game                within four minutes
skewed terminal clock       *before gates opened*          hours after the game
offline stand backfill      during the outage window       one shared instant
==========================  =============================  ======================

None of the three is flagged. A pipeline has to find them the way it would find
them in production: by comparing an event time against the game's gates-open
time, by grouping on a transaction id, by noticing that a stand's whole mid-game
batch shares one arrival timestamp. A generator that writes an ``is_suspect``
column produces a fixture that tests the column instead of the detector, and the
detector is the thing that will be wrong in production.

Why the three populations are kept disjoint
-------------------------------------------
Every one of them is asserted at an exact count. If a skewed-clock row were also
chosen for duplication there would be 181 rows with a pre-gates timestamp rather
than 180, and the test that caught it would report a mystery instead of a cause.
The offline stand is excluded from the other two for the same reason: its
signature is a large ingest lag, which the skewed-clock rows also have, so a
detector scoped to one stand and one game must not find both.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from . import reference as ref
from .config import AnomalyPlan, SeedConfig
from .games import GameContext
from .util import (
    HOUR,
    MINUTE,
    choose_exactly,
    concat_columns,
    ids,
    minutes_to_seconds,
    money,
    pick,
    to_timestamps,
)

# Three-component spend curve in minutes relative to first pitch: the pre-game
# rush while people find their seats, the early-innings peak, and a late-innings
# decline that stops at the alcohol cutoff. One peak would understate staffing
# need at both of the moments it matters.
SPEND_SHARES = np.array([0.35, 0.40, 0.25])
PREGAME_RUSH_MIN = (-85.0, 0.0)
EARLY_INNINGS = (45.0, 22.0)
LATE_INNINGS = (105.0, 30.0)
LAST_CALL_MIN = 170.0
# Two minutes inside gates-open, so that no *legitimate* row can land before its
# gate opened and the only rows that do are the planted ones.
EARLIEST_SALE_MIN = -(ref.GATES_OPEN_LEAD_MINUTES - 2)

BASKET_SIZE_LAMBDA = 1.3
NORMAL_INGEST_LAG_MIN = (0.1, 4.0)

# Share of baskets discounted on a date that ran a menu promotion, and how deep.
MENU_DISCOUNT_SHARE = 0.40
MENU_DISCOUNT_RANGE = (0.20, 0.50)

# How long after the final out a skewed terminal's delayed batch shows up.
SKEWED_BATCH_ARRIVAL_MIN = (95.0, 600.0)

# Backfilled baskets are reconstructed rather than sampled, so their amounts need
# a plausible spread of their own.
BACKFILL_BASKET_USD = (7.0, 48.0)

# Where an ordinary sale by the offline stand gets moved to when it lands inside
# the outage window: the pre-outage rush, not deleted. The stand's revenue for
# the night should stay plausible.
PRE_OUTAGE_PULLBACK_MIN = (5.0, 38.0)


def build_concession_transactions(
    cfg: SeedConfig, contexts: list[GameContext]
) -> pd.DataFrame:
    """Basket-grain concession sales for the season, defects included."""
    rng = cfg.rng("concession_transactions")

    stands = np.array(ref.values(ref.CONCESSION_STANDS, 0), dtype=object)
    stand_p = ref.weights(ref.CONCESSION_STANDS, 3)
    registers = {row[0]: row[4] for row in ref.CONCESSION_STANDS}

    item_price = np.array([row[3] for row in ref.MENU_ITEMS], dtype=float)
    item_category = np.array([row[2] for row in ref.MENU_ITEMS], dtype=object)
    item_p = ref.weights(ref.MENU_ITEMS, 4)

    tenders = ref.values(ref.TENDER_TYPES, 0)
    tender_p = ref.weights(ref.TENDER_TYPES, 1)

    roster = ref.staff_roster()
    cashiers = np.concatenate([roster["CONCESSION_CASHIER"], roster["BARTENDER"]])

    parts: list[dict[str, np.ndarray]] = []

    for ctx in contexts:
        n = max(1, int(round(ctx.turnstile_attendance * cfg.scale.txns_per_100_fans / 100.0)))

        component = rng.choice(3, size=n, p=SPEND_SHARES)
        offset_min = np.where(
            component == 0,
            rng.uniform(*PREGAME_RUSH_MIN, size=n),
            np.where(
                component == 1,
                rng.normal(*EARLY_INNINGS, size=n),
                rng.normal(*LATE_INNINGS, size=n),
            ),
        )
        offset_min = np.clip(offset_min, EARLIEST_SALE_MIN, LAST_CALL_MIN)
        txn_s = ctx.first_pitch_s + minutes_to_seconds(offset_min)

        stand_id = pick(rng, stands, stand_p, n)
        register_count = np.array([registers[s] for s in stand_id], dtype=float)
        register_no = 1 + (rng.random(n) * register_count).astype(np.int64)

        # Basket contents as a padded matrix masked by item count: the vectorized
        # equivalent of looping over each basket, at a fraction of the cost.
        item_count = np.clip(1 + rng.poisson(BASKET_SIZE_LAMBDA, n), 1, ref.MAX_BASKET_ITEMS)
        picks = rng.choice(len(ref.MENU_ITEMS), size=(n, ref.MAX_BASKET_ITEMS), p=item_p)
        included = np.arange(ref.MAX_BASKET_ITEMS)[None, :] < item_count[:, None]
        gross = money((item_price[picks] * included).sum(axis=1))

        # Menu discounts exist only on dates that ran a menu promotion. A flat
        # discount rate across the season would hide the one effect a promo-night
        # P&L is actually trying to measure.
        if ctx.menu_discount_active:
            discounted = rng.random(n) < MENU_DISCOUNT_SHARE
            discount = money(
                np.where(discounted, gross * rng.uniform(*MENU_DISCOUNT_RANGE, size=n), 0.0)
            )
        else:
            discount = np.zeros(n)

        taxable = gross - discount
        tax = money(taxable * ref.SALES_TAX_RATE)

        parts.append(
            {
                "txn_id": ids(f"TXN-{ctx.game_id}-", n),
                "game_id": np.full(n, ctx.game_id, dtype=object),
                "stand_id": stand_id,
                "terminal_id": np.array(
                    [f"{s}-T{r:02d}" for s, r in zip(stand_id, register_no, strict=True)],
                    dtype=object,
                ),
                "cashier_staff_id": cashiers[rng.integers(0, cashiers.size, size=n)],
                "txn_ts": to_timestamps(txn_s),
                "ingested_ts": to_timestamps(
                    txn_s + minutes_to_seconds(rng.uniform(*NORMAL_INGEST_LAG_MIN, size=n))
                ),
                "item_count": item_count,
                "primary_category": item_category[picks[:, 0]],
                "gross_amount_usd": gross,
                "discount_amount_usd": discount,
                "tax_amount_usd": tax,
                "net_amount_usd": money(taxable + tax),
                "tender_type": pick(rng, tenders, tender_p, n),
            }
        )

    txns = concat_columns(parts)
    txns = _inject_defects(cfg, txns, contexts)
    return txns.sort_values(["game_id", "txn_ts", "txn_id"], kind="stable").reset_index(drop=True)


def _inject_defects(
    cfg: SeedConfig, txns: pd.DataFrame, contexts: list[GameContext]
) -> pd.DataFrame:
    """Plant the offline stand, the skewed clocks, and the POS retries."""
    plan = cfg.anomalies
    # A stream of its own, so retuning one count does not move which rows the
    # other two defects land on. Without that, bumping ``late_txn_count`` by one
    # rewrites every defect row in the fixture and the diff is unreviewable.
    rng = cfg.rng("anomalies")
    offline_ctx = contexts[plan.offline_stand_game_index]

    txns = _apply_offline_stand(rng, txns, plan, offline_ctx)

    # Candidates for the remaining two defects: everything that is not the
    # offline stand and not the offline game.
    eligible = txns.index[
        (txns["game_id"] != offline_ctx.game_id) & (txns["stand_id"] != plan.offline_stand_id)
    ].to_numpy()

    skewed = choose_exactly(rng, eligible, plan.late_txn_count)
    _apply_clock_skew(rng, txns, plan, contexts, skewed)

    retries = _build_retries(
        rng, txns, plan, np.setdiff1d(eligible, skewed, assume_unique=True)
    )
    backfill = _build_backfill(rng, plan, offline_ctx)
    return pd.concat([txns, backfill, retries], ignore_index=True)


def _apply_offline_stand(
    rng: np.random.Generator, txns: pd.DataFrame, plan: AnomalyPlan, ctx: GameContext
) -> pd.DataFrame:
    """Move the offline stand's ordinary sales out of the outage window.

    From the warehouse's point of view the terminal simply stopped reporting for
    75 minutes, so there must be no ordinary row inside the window — otherwise
    the held batch is not the whole of what the stand sold during the outage and
    the backfill count stops being assertable.
    """
    start_s = ctx.first_pitch_s + plan.offline_window_start_offset_min * MINUTE
    end_s = start_s + plan.offline_window_minutes * MINUTE

    window = (
        (txns["game_id"] == ctx.game_id)
        & (txns["stand_id"] == plan.offline_stand_id)
        & (txns["txn_ts"] >= to_timestamps([start_s])[0])
        & (txns["txn_ts"] < to_timestamps([end_s])[0])
    )
    count = int(window.sum())
    if not count:
        return txns

    moved_s = start_s - minutes_to_seconds(rng.uniform(*PRE_OUTAGE_PULLBACK_MIN, size=count))
    txns.loc[window, "txn_ts"] = to_timestamps(moved_s)
    txns.loc[window, "ingested_ts"] = to_timestamps(
        moved_s + minutes_to_seconds(rng.uniform(*NORMAL_INGEST_LAG_MIN, size=count))
    )
    return txns


def _apply_clock_skew(
    rng: np.random.Generator,
    txns: pd.DataFrame,
    plan: AnomalyPlan,
    contexts: list[GameContext],
    rows: np.ndarray,
) -> None:
    """Backdate the event time and delay the arrival time, in place.

    Both halves matter. Backdating alone is a bad clock, which a sanity check on
    event time catches. Late arrival alone is ordinary late data, which a
    watermark handles. Together they are the case where neither timestamp can be
    trusted on its own, and the only way to place the row in the right game is
    the ``game_id`` it carries.
    """
    by_game = {ctx.game_id: ctx for ctx in contexts}
    game_ids = txns.loc[rows, "game_id"].to_numpy()
    gates_open_s = np.array([by_game[g].gates_open_s for g in game_ids], dtype=np.int64)
    final_out_s = np.array([by_game[g].final_out_s for g in game_ids], dtype=np.int64)

    skew_hours = rng.uniform(*plan.late_txn_skew_hours, size=rows.size)
    txns.loc[rows, "txn_ts"] = to_timestamps(
        gates_open_s - np.rint(skew_hours * HOUR).astype(np.int64)
    )
    txns.loc[rows, "ingested_ts"] = to_timestamps(
        final_out_s + minutes_to_seconds(rng.uniform(*SKEWED_BATCH_ARRIVAL_MIN, size=rows.size))
    )


def _build_retries(
    rng: np.random.Generator, txns: pd.DataFrame, plan: AnomalyPlan, candidates: np.ndarray
) -> pd.DataFrame:
    """Verbatim re-submissions of baskets whose acknowledgement was never seen.

    Identical ``txn_id`` and identical amounts — the row is a true duplicate, not
    a correction. Only ``ingested_ts`` moves, because the retry is a second
    delivery of one sale rather than a second sale. Anything deduplicating on
    ``txn_id`` and keeping the latest arrival gets the right answer; anything
    summing ``net_amount_usd`` without deduplicating overstates revenue.
    """
    rows = choose_exactly(rng, candidates, plan.duplicate_txn_count)
    retries = txns.loc[rows].copy()
    arrival_s = retries["ingested_ts"].to_numpy().astype("datetime64[s]").astype(np.int64)
    retries["ingested_ts"] = to_timestamps(
        arrival_s + minutes_to_seconds(rng.uniform(0.5, 14.0, size=rows.size))
    )
    return retries


def _build_backfill(rng: np.random.Generator, plan: AnomalyPlan, ctx: GameContext) -> pd.DataFrame:
    """The batch the offline stand held locally and uploaded after the game.

    Every row shares one ``ingested_ts``. A bulk replay does not trickle, and
    that single shared arrival instant is the signature worth detecting: it is
    what distinguishes a backfill from a stand that was merely slow.
    """
    count = plan.offline_backfill_count
    start_s = ctx.first_pitch_s + plan.offline_window_start_offset_min * MINUTE
    end_s = start_s + plan.offline_window_minutes * MINUTE
    upload_s = ctx.final_out_s + plan.offline_backfill_upload_delay_min * MINUTE

    txn_s = np.sort(rng.integers(start_s, end_s, size=count))
    item_count = np.clip(1 + rng.poisson(BASKET_SIZE_LAMBDA, count), 1, ref.MAX_BASKET_ITEMS)
    gross = money(rng.uniform(*BACKFILL_BASKET_USD, size=count) * np.sqrt(item_count))
    tax = money(gross * ref.SALES_TAX_RATE)

    registers = {row[0]: row[4] for row in ref.CONCESSION_STANDS}[plan.offline_stand_id]
    roster = ref.staff_roster()["CONCESSION_CASHIER"]
    categories = np.array([row[2] for row in ref.MENU_ITEMS], dtype=object)
    tenders = ref.values(ref.TENDER_TYPES, 0)
    tender_p = ref.weights(ref.TENDER_TYPES, 1)

    return pd.DataFrame(
        {
            "txn_id": ids(f"TXN-{ctx.game_id}-BF", count, width=4),
            "game_id": np.full(count, ctx.game_id, dtype=object),
            "stand_id": np.full(count, plan.offline_stand_id, dtype=object),
            "terminal_id": np.array(
                [
                    f"{plan.offline_stand_id}-T{r:02d}"
                    for r in rng.integers(1, registers + 1, size=count)
                ],
                dtype=object,
            ),
            "cashier_staff_id": roster[rng.integers(0, roster.size, size=count)],
            "txn_ts": to_timestamps(txn_s),
            "ingested_ts": to_timestamps(np.full(count, upload_s, dtype=np.int64)),
            "item_count": item_count,
            "primary_category": categories[rng.integers(0, categories.size, size=count)],
            "gross_amount_usd": gross,
            "discount_amount_usd": np.zeros(count),
            "tax_amount_usd": tax,
            "net_amount_usd": money(gross + tax),
            "tender_type": pick(rng, tenders, tender_p, count),
        }
    )
