"""
Silver conformance: deciding which game a row belongs to, and whether the gates
and the ticket office agree about how many people came.

Both functions here exist because a calendar date is not a baseball game.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F  # noqa: N812

# How far outside the published game clock a row may fall and still belong to the
# game.
#
# Before gates open: terminals are commissioned and tested on the concourse
# before the public is admitted, so a handful of legitimate sales land in the
# hour before the gates do. 60 minutes is inside the 90-minute gates-open lead,
# which keeps the window from reaching back into the previous day.
#
# After the final out: concession stands close out, and the last baskets are
# rung up well after the game ends. 120 minutes covers closeout without
# colliding with the next day's pre-gate window.
PRE_GATES_MINUTES = 60
POST_FINAL_OUT_MINUTES = 120

# Columns the game dimension must supply. Names match the existing dimension;
# this module neither renames nor restructures it.
GAME_WINDOW_COLUMNS = ("game_id", "game_date", "gates_open_ts", "final_out_ts")


def _event_windows(
    games: DataFrame,
    pre_minutes: int,
    post_minutes: int,
    pitch_column: str,
) -> DataFrame:
    """The game dimension reduced to one closed event window per game."""
    missing = [c for c in GAME_WINDOW_COLUMNS if c not in games.columns]
    if missing:
        raise ValueError(f"game dimension is missing columns {missing}")

    # Fall back to gates-open as the window centre when the dimension has no
    # first-pitch column. The centre is only used to break a tie between two
    # overlapping windows, so a coarser value degrades tie-breaking rather than
    # assignment.
    centre = pitch_column if pitch_column in games.columns else "gates_open_ts"

    return games.select(
        F.col("game_id").alias("_w_game_id"),
        F.col("game_date").alias("_w_game_date"),
        (F.col("gates_open_ts") - F.expr(f"INTERVAL {int(pre_minutes)} MINUTES")).alias("_w_open"),
        (F.col("final_out_ts") + F.expr(f"INTERVAL {int(post_minutes)} MINUTES")).alias("_w_close"),
        F.col(centre).alias("_w_centre"),
    )


def assign_game_by_event_window(
    txns: DataFrame,
    games: DataFrame,
    *,
    line_key: str = "txn_line_id",
    event_ts_column: str = "txn_ts",
    pre_minutes: int = PRE_GATES_MINUTES,
    post_minutes: int = POST_FINAL_OUT_MINUTES,
    pitch_column: str = "actual_first_pitch_ts",
) -> DataFrame:
    """Assign each transaction to a game by event-time window containment.

    The bug this replaces
    ---------------------
    The obvious assignment is ``DATE(txn_ts) = games.game_date``, and it is wrong
    for every night game. First pitch is 19:05, the game ends near 22:10, and
    stands close out past midnight — so the last tranche of a Tuesday night
    game's sales carry a Wednesday date. Calendar-date assignment moves that
    revenue onto the *next* home date, which on a getaway day is a different game
    entirely and on a road date is no game at all. The error is not random: it
    strips late-evening revenue off every night game and piles it onto whatever
    came next, which is precisely the revenue the late-innings spend curve is
    there to measure.

    Nor can the game id the terminal stamped be trusted, for the same reason.
    Terminals derive it from their own local date; a terminal with a skewed clock
    (see ``kingsgen.concessions``) stamps it confidently and wrongly. The
    source's value is preserved as ``source_game_id`` so the disagreement is
    auditable instead of overwritten, and ``is_game_reassigned`` marks the rows
    where the two differ.

    Arrival time is deliberately not consulted. A batch uploaded by an offline
    stand nine hours after the final out is still that game's revenue; late
    arrival is a property of the network, not of the sale. That is what makes
    this assignment correct for late-arriving data and a calendar- or
    ingest-based one incorrect.

    Rows whose event time falls in no window keep a null ``game_id`` and are
    flagged ``is_outside_event_window``. They are not forced into the nearest
    game: a pre-gates timestamp from a miscommissioned terminal is a clock
    defect, and quietly assigning it to a game converts a detectable defect into
    silently misattributed money.

    Precondition: ``txns`` is unique on ``line_key``. Run
    :func:`kings_ops.transforms.bronze.dedupe_pos_lines` first — rows sharing a
    key are collapsed to the latest arrival here, which is the right answer but
    arrived at as a side effect of fan-out control rather than as a deliberate
    deduplication, and it reports nothing about what it dropped.
    """
    for col in (line_key, event_ts_column):
        if col not in txns.columns:
            raise ValueError(f"assign_game_by_event_window: input is missing column '{col}'")

    windows = _event_windows(games, pre_minutes, post_minutes, pitch_column)

    source = (
        txns.withColumn("source_game_id", F.col("game_id")).drop("game_id")
        if "game_id" in txns.columns
        else txns.withColumn("source_game_id", F.lit(None).cast("string"))
    )

    event_ts = F.col(event_ts_column)
    joined = source.join(
        windows,
        on=(event_ts >= F.col("_w_open")) & (event_ts <= F.col("_w_close")),
        how="left",
    )

    # Windows are disjoint for a normal schedule, but a doubleheader or a
    # rain-delayed game running long can overlap the next window. Ranking by
    # distance to the window centre keeps exactly one row per transaction, so
    # revenue can never be double-counted by a fan-out — the failure mode that
    # makes a range join dangerous in a money pipeline.
    #
    # The partition is the line key, which means this collapses rows that share
    # one. That is a precondition, not a feature: the input is expected to have
    # been through ``dedupe_pos_lines`` already. The secondary ordering is the
    # safety net for when it has not — it makes the surviving copy the latest
    # arrival, which is the same copy dedupe would have kept, so the two
    # functions cannot disagree about which row is authoritative. Without it the
    # survivor would be arbitrary, and a correction carried by a re-submission
    # would be kept or lost depending on the plan.
    order = [
        F.abs(F.unix_timestamp(event_ts) - F.unix_timestamp(F.col("_w_centre"))).asc_nulls_last()
    ]
    for tiebreak in ("_ingest_ts", "_source_file"):
        if tiebreak in source.columns:
            order.append(F.col(tiebreak).desc_nulls_last())
    nearest = Window.partitionBy(line_key).orderBy(*order)

    return (
        joined.withColumn("_window_rank", F.row_number().over(nearest))
        .filter(F.col("_window_rank") == 1)
        .withColumn("game_id", F.col("_w_game_id"))
        .withColumn("game_date", F.col("_w_game_date"))
        .withColumn("is_outside_event_window", F.col("_w_game_id").isNull())
        .withColumn(
            "is_game_reassigned",
            F.col("_w_game_id").isNotNull()
            & F.col("source_game_id").isNotNull()
            & (F.col("_w_game_id") != F.col("source_game_id")),
        )
        .drop("_window_rank", "_w_game_id", "_w_game_date", "_w_open", "_w_close", "_w_centre")
    )


# Scan results that represent a person actually entering the ballpark. DUPLICATE,
# INVALID and UNKNOWN_CREDENTIAL are scan *attempts* that were refused at the
# gate, and counting them as admissions is the standard way to overstate
# attendance by a percent or two.
ADMITTED_SCAN_RESULTS: tuple[str, ...] = ("ACCEPTED",)

# Share of reported attendance the scan count may differ by before the game is
# called a mismatch. Gates are hand-counted when a scanner fails and comped
# entries are not always scanned, so exact agreement is not the expected state;
# 2% is wide enough not to cry wolf and narrow enough to catch a gate whose
# scanner was offline for an hour.
RECONCILIATION_TOLERANCE_PCT = 2.0


def reconcile_attendance_vs_scans(
    scans: DataFrame,
    games: DataFrame,
    *,
    tolerance_pct: float = RECONCILIATION_TOLERANCE_PCT,
    admitted_results: tuple[str, ...] = ADMITTED_SCAN_RESULTS,
    attendance_column: str = "turnstile_attendance",
) -> DataFrame:
    """Per-game comparison of reported attendance against distinct admitted scans.

    Two independent systems count the same crowd: the ticket office reports
    turnstile attendance on the game record, and the gate scanners emit one row
    per scan. They disagree, and the shape of the disagreement is diagnostic —
    a single gate's scanner dropping off the network under-counts, while
    re-scanning a jammed turnstile over-counts.

    The count is ``DISTINCT scan_id``, not ``COUNT(*)``. Handheld scanners bulk
    upload when they regain the network and re-send rows they already sent, so a
    plain count inflates exactly the gates that had connectivity trouble — the
    ones whose numbers are already suspect.

    The join starts from the game dimension, so a game with no scans at all
    appears with zero rather than vanishing. A reconciliation report that drops
    the games it cannot reconcile is worse than no report: it looks clean.
    """
    if attendance_column not in games.columns:
        raise ValueError(f"game dimension is missing column '{attendance_column}'")

    admitted = (
        scans.filter(F.col("scan_result").isin(list(admitted_results)))
        .groupBy("game_id")
        .agg(F.count_distinct("scan_id").alias("scanned_admissions"))
    )

    reported = F.col("reported_attendance")
    scanned = F.col("scanned_admissions")
    variance = F.col("scan_variance")

    return (
        games.select(
            "game_id",
            "game_date",
            F.col(attendance_column).cast("long").alias("reported_attendance"),
        )
        .join(admitted, on="game_id", how="left")
        .withColumn("scanned_admissions", F.coalesce(scanned, F.lit(0)).cast("long"))
        .withColumn("scan_variance", scanned - reported)
        # Null rather than zero or infinity when nobody was reported: a
        # percentage of zero attendance is undefined, and a zero here would read
        # as a clean reconciliation.
        .withColumn(
            "scan_variance_pct",
            F.when(reported > 0, F.round(variance * 100.0 / reported, 4)),
        )
        .withColumn(
            "is_within_tolerance",
            F.when(
                reported > 0, F.abs(F.col("scan_variance_pct")) <= F.lit(float(tolerance_pct))
            ).otherwise(F.lit(False)),
        )
        .withColumn(
            "reconciliation_status",
            F.when(reported <= 0, F.lit("NO_REPORTED_ATTENDANCE"))
            .when(scanned == 0, F.lit("NO_SCANS"))
            .when(F.col("is_within_tolerance"), F.lit("MATCHED"))
            .when(variance < 0, F.lit("UNDER_SCANNED"))
            .otherwise(F.lit("OVER_SCANNED")),
        )
    )
