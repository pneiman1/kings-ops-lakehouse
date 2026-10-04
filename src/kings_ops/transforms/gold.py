"""
Gold: per-cap concession spend by game.

Per-cap — revenue divided by people in the building — is the metric concessions
operations is actually run on. Total revenue tracks attendance, so it says
nothing about whether a promotion, a menu change or a new stand layout worked.
Per-cap is the number that moves when the operation changes rather than when the
crowd does.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F  # noqa: N812

# MERCH is excluded deliberately. A replica cap is a $42 single-purchase souvenir
# with a conversion rate near zero; leaving it in makes per-cap jump on
# giveaway nights for a reason that has nothing to do with food and beverage
# operations. Merch per-cap is a real metric — it is a different one.
CONCESSION_CATEGORIES: tuple[str, ...] = ("FOOD", "ALCOHOL", "NA_BEVERAGE")


def concession_per_cap_by_game(
    pos_lines: DataFrame,
    games: DataFrame,
    *,
    categories: tuple[str, ...] = CONCESSION_CATEGORIES,
    attendance_column: str = "turnstile_attendance",
) -> DataFrame:
    """Per-game concession revenue, attendance, and spend per attendee.

    Expects ``pos_lines`` already deduplicated by
    :func:`kings_ops.transforms.bronze.dedupe_pos_lines` and game-assigned by
    :func:`kings_ops.transforms.silver.assign_game_by_event_window`. Both matter
    to the result and in opposite directions: duplicate POS submissions inflate
    the numerator, and calendar-date game assignment moves late-evening revenue
    onto the following home date. Running this on raw bronze produces a number
    that looks entirely reasonable and is wrong on both counts.

    Revenue is ``gross_amount_usd``, which is pre-tax. Tax is excluded because
    two terminals ran for three weeks with a zero tax rate (see the POS contract
    and the M2 lab), so a tax-inclusive per-cap would show those stands as
    cheaper than their neighbours — reporting a commissioning error as a
    consumer-behaviour finding.

    Attendance is turnstile attendance from the game dimension, not tickets sold.
    A no-show buys nothing, so dividing by tickets sold understates per-cap by
    the no-show rate and does so unevenly: no-show rates are highest on exactly
    the promotional dates whose per-cap is being scrutinised.

    Rows with a null ``game_id`` — outside every event window, flagged upstream —
    are excluded from the numerator rather than spread across games. The join
    starts from the game dimension, so a game with no concession sales reports
    zero revenue and a zero per-cap instead of disappearing from the report.
    """
    required = ("game_id", "txn_id", "category", "quantity", "gross_amount_usd")
    missing = [c for c in required if c not in pos_lines.columns]
    if missing:
        raise ValueError(f"concession_per_cap_by_game: POS input is missing columns {missing}")
    if attendance_column not in games.columns:
        raise ValueError(f"game dimension is missing column '{attendance_column}'")

    revenue = (
        pos_lines.filter(F.col("game_id").isNotNull())
        .filter(F.col("category").isin(list(categories)))
        .groupBy("game_id")
        .agg(
            F.sum("gross_amount_usd").alias("_revenue"),
            # Basket count, not line count: per-cap's companion metric is
            # transactions per attendee, and a basket is the transaction a guest
            # experiences. Counting lines would make a three-item order look
            # like three visits to the stand.
            F.count_distinct("txn_id").alias("_baskets"),
            F.sum("quantity").alias("_items"),
        )
    )

    attendance = F.col("attendance")
    revenue_usd = F.col("concession_revenue_usd")

    return (
        games.select(
            "game_id",
            "game_date",
            F.col(attendance_column).cast("long").alias("attendance"),
        )
        .join(revenue, on="game_id", how="left")
        .withColumn("concession_revenue_usd", F.round(F.coalesce("_revenue", F.lit(0.0)), 2))
        .withColumn("basket_count", F.coalesce("_baskets", F.lit(0)).cast("long"))
        .withColumn("items_sold", F.coalesce("_items", F.lit(0)).cast("long"))
        # Null, not zero, when attendance is missing or zero. A per-cap of 0.0
        # for a game nobody attended would be averaged into season figures as a
        # real observation and drag them down; null is excluded by AVG, which is
        # the arithmetic the metric wants.
        .withColumn(
            "per_cap_usd",
            F.when(attendance > 0, F.round(revenue_usd / attendance, 4)),
        )
        .withColumn(
            "baskets_per_cap",
            F.when(attendance > 0, F.round(F.col("basket_count") / attendance, 4)),
        )
        .drop("_revenue", "_baskets", "_items")
    )
