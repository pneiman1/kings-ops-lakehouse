"""
Bronze-to-silver entry transforms: making a faithful record usable without
making it dishonest.

Bronze is append-only and keeps everything the source sent, including the same
row twice. That is the right choice for bronze (see
``pipelines/bronze/bronze_streaming.py``) and the wrong choice for anything that
sums money. Deduplication therefore happens *here*, on read, as a transform —
not in bronze by mutating the table, and not in gold by hoping ``DISTINCT``
covers it.

Why a transform rather than a MERGE into bronze
-----------------------------------------------
Rewriting bronze to collapse duplicates destroys the ability to answer "how many
times did the terminal send this?", which is the question that diagnoses the
retry storm in the first place. The duplicate rows stay on disk; this function
decides which one is authoritative for downstream use.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F  # noqa: N812

from kings_ops.contracts.definitions import get_contract

# The POS contract's declared primary key. Read from the contract rather than
# written out again here: a key that is restated in a second place is a key that
# will eventually disagree with itself.
POS_LINE_KEY: tuple[str, ...] = get_contract("pos").primary_key

# Bronze audit column stamped at ingestion. Arrival time, not event time — the
# distinction is the whole point of this module.
INGEST_TS_COLUMN = "_ingest_ts"

# Secondary ordering key. Two submissions of the same batch land in two files, so
# when ingest timestamps collide the file path still separates them.
SOURCE_FILE_COLUMN = "_source_file"


def dedupe_pos_lines(
    df: DataFrame,
    *,
    key: tuple[str, ...] = POS_LINE_KEY,
    ingest_ts_column: str = INGEST_TS_COLUMN,
) -> DataFrame:
    """One row per POS line key, keeping the latest arrival.

    POS terminals re-submit a whole batch when an upload is not acknowledged, so
    the same ``txn_line_id`` arrives two or three times with the same event time
    and a later ``_ingest_ts``. The last arrival wins because a re-submission may
    carry a correction — a voided line, an amended quantity — and an earlier copy
    would silently revert it.

    Rows with a null key are kept, each as its own row. They cannot be
    deduplicated (null is not equal to null, so there is no group to collapse),
    and dropping them here would quietly lose data that bronze went to some
    trouble to retain. They are expected to be absent in practice: the POS
    contract requires ``txn_line_id`` to be non-null and quarantine catches the
    violations, so a null arriving here means the quarantine predicate has a bug
    and should be visible downstream rather than swallowed.

    Null ``_ingest_ts`` sorts last, so a row that somehow lost its audit stamp
    never beats a row that has one.
    """
    missing = [c for c in (*key, ingest_ts_column) if c not in df.columns]
    if missing:
        raise ValueError(f"dedupe_pos_lines: input is missing columns {missing}")

    key_cols = [F.col(c) for c in key]
    key_is_null = F.lit(False)
    for col in key_cols:
        key_is_null = key_is_null | col.isNull()

    order = [F.col(ingest_ts_column).desc_nulls_last()]
    if SOURCE_FILE_COLUMN in df.columns:
        order.append(F.col(SOURCE_FILE_COLUMN).desc_nulls_last())

    ranked = df.withColumn(
        "_dedupe_rank",
        F.row_number().over(Window.partitionBy(*key_cols).orderBy(*order)),
    )
    # The null-key escape hatch: those rows all land in one partition and would
    # be collapsed to a single row by the rank filter, which is the one outcome
    # this function must not produce.
    return ranked.filter((F.col("_dedupe_rank") == 1) | key_is_null).drop("_dedupe_rank")


def pos_duplicate_counts(
    df: DataFrame,
    *,
    key: tuple[str, ...] = POS_LINE_KEY,
) -> DataFrame:
    """Arrival count per POS line key, for keys that arrived more than once.

    The companion to :func:`dedupe_pos_lines`: that function decides what silver
    sees, this one preserves what was dropped and why. A dedupe that reports
    nothing is indistinguishable from a dedupe that is broken, and the retry
    volume per terminal is the signal that tells operations which terminal to
    re-image.
    """
    key_list = list(key)
    return (
        df.filter(" AND ".join(f"{c} IS NOT NULL" for c in key_list))
        .groupBy(*key_list)
        .agg(F.count(F.lit(1)).alias("arrival_count"))
        .filter(F.col("arrival_count") > 1)
    )
