"""
Tests for ``kings_ops.transforms``, against a local ``local[2]`` SparkSession.

No cluster, no workspace, no Databricks connection. That is the whole point of
the transform layer taking and returning DataFrames: the logic that decides how
much money a game made is asserted here, in seconds, on a laptop. Logic left in
a notebook cell can only be checked by running the notebook on a cluster and
looking at it.

The fixtures below are small and hand-written rather than sampled from the
generated season. Both have a place — the generated fixture proves the shapes
hold at volume — but a per-cap assertion is only meaningful if the expected
number can be computed by hand, and a dedupe assertion is only meaningful if the
duplicate was placed deliberately.

PySpark is an optional dependency (``pip install -e '.[spark]'``); it is supplied
by the Databricks runtime in production and is not a runtime dependency of this
library. These tests skip rather than fail where it is absent.
"""

from __future__ import annotations

import ast
from datetime import date, datetime
from pathlib import Path

import pytest

pytest.importorskip("pyspark", reason="pyspark is an optional dev dependency")

from pyspark.sql import functions as F  # noqa: E402, N812

from kings_ops.transforms.adapter import TableIO, local_session, widget_values  # noqa: E402
from kings_ops.transforms.bronze import dedupe_pos_lines, pos_duplicate_counts  # noqa: E402
from kings_ops.transforms.gold import concession_per_cap_by_game  # noqa: E402
from kings_ops.transforms.silver import (  # noqa: E402
    assign_game_by_event_window,
    reconcile_attendance_vs_scans,
)

pytestmark = pytest.mark.spark

REPO_ROOT = Path(__file__).resolve().parents[1]

GAMES_SCHEMA = (
    "game_id string, game_date date, gates_open_ts timestamp, "
    "actual_first_pitch_ts timestamp, final_out_ts timestamp, "
    "turnstile_attendance long, tickets_sold long"
)

# Bronze POS shape: the contract columns this layer reads, plus the audit columns
# stamped by the ingestion pipeline.
POS_SCHEMA = (
    "txn_line_id string, txn_id string, game_id string, terminal_id string, "
    "sku string, category string, quantity int, gross_amount_usd double, "
    "tax_amount_usd double, txn_ts timestamp, _ingest_ts timestamp, _source_file string"
)

SCAN_SCHEMA = (
    "scan_id string, game_id string, gate string, scan_result string, "
    "scan_ts timestamp, _ingest_ts timestamp"
)

# Three consecutive home dates. H01 and H02 are night games, H03 a day game.
# The night games are what make calendar-date assignment wrong: first pitch
# 19:05, final out past 22:00, and the stands close out after midnight.
H01_DATE = date(2027, 6, 10)
H02_DATE = date(2027, 6, 11)
H03_DATE = date(2027, 6, 12)

GAME_ROWS = [
    (
        "LVK2027-H01",
        H01_DATE,
        datetime(2027, 6, 10, 17, 35),  # gates open, 90 min before first pitch
        datetime(2027, 6, 10, 19, 5),
        datetime(2027, 6, 10, 22, 10),
        1000,
        1120,
    ),
    (
        "LVK2027-H02",
        H02_DATE,
        datetime(2027, 6, 11, 17, 35),
        datetime(2027, 6, 11, 19, 5),
        datetime(2027, 6, 11, 22, 15),
        1000,
        1150,
    ),
    (
        "LVK2027-H03",
        H03_DATE,
        datetime(2027, 6, 12, 11, 35),
        datetime(2027, 6, 12, 13, 5),
        datetime(2027, 6, 12, 16, 0),
        800,
        900,
    ),
]


@pytest.fixture(scope="session")
def spark():
    """One local session for the whole module.

    Session-scoped because starting a JVM costs more than every test in this
    file put together, and nothing here mutates session state.
    """
    session = local_session("kings-ops-transforms-tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def games(spark):
    return spark.createDataFrame(GAME_ROWS, GAMES_SCHEMA)


def pos_row(
    line_id,
    *,
    txn_id="TXN-1",
    game_id="LVK2027-H01",
    terminal_id="ST-101-T01",
    sku="SKU-1001",
    category="FOOD",
    quantity=1,
    gross=7.50,
    tax=0.63,
    txn_ts=datetime(2027, 6, 10, 19, 30),
    ingest_ts=datetime(2027, 6, 10, 19, 32),
    source_file="batch-a.json",
):
    """One bronze POS line. Defaults are an ordinary mid-game hot dog."""
    return (
        line_id,
        txn_id,
        game_id,
        terminal_id,
        sku,
        category,
        quantity,
        gross,
        tax,
        txn_ts,
        ingest_ts,
        source_file,
    )


def scan_rows(
    game_id,
    count,
    *,
    result="ACCEPTED",
    first=0,
    scan_ts=datetime(2027, 6, 10, 18, 30),
):
    """``count`` scans for one game, with stable ids so re-uploads can be replayed."""
    return [
        (f"SCN-{game_id}-{i:04d}", game_id, "HOME_PLATE", result, scan_ts, scan_ts)
        for i in range(first, first + count)
    ]


# --------------------------------------------------------------------------- #
# Bronze — deduplication of re-submitted POS batches
# --------------------------------------------------------------------------- #


class TestDedupePosLines:
    def test_keeps_latest_ingest_timestamp(self, spark):
        """The last arrival wins, and it wins with its own payload.

        A re-submitted batch may carry a correction — here the quantity is
        amended from 2 to 1 and the amount halves. Keeping the earliest row
        would silently revert the correction, which is worse than keeping both:
        the number would look clean and be stale.
        """
        df = spark.createDataFrame(
            [
                pos_row(
                    "POS-1",
                    quantity=2,
                    gross=15.00,
                    ingest_ts=datetime(2027, 6, 10, 19, 32),
                    source_file="batch-a.json",
                ),
                pos_row(
                    "POS-1",
                    quantity=1,
                    gross=7.50,
                    ingest_ts=datetime(2027, 6, 10, 19, 41),
                    source_file="batch-c.json",
                ),
                pos_row(
                    "POS-1",
                    quantity=2,
                    gross=15.00,
                    ingest_ts=datetime(2027, 6, 10, 19, 35),
                    source_file="batch-b.json",
                ),
            ],
            POS_SCHEMA,
        )

        out = dedupe_pos_lines(df).collect()

        assert len(out) == 1
        assert out[0]["quantity"] == 1
        assert out[0]["gross_amount_usd"] == pytest.approx(7.50)
        assert out[0]["_ingest_ts"] == datetime(2027, 6, 10, 19, 41)
        assert out[0]["_source_file"] == "batch-c.json"

    def test_does_not_collapse_lines_within_one_basket(self, spark):
        """A repeated ``txn_id`` is the basket fan-out, not a duplicate.

        This is the test that pins the grain. Deduplicating on the basket id
        would delete every item but one from every multi-item order — a 60%
        revenue loss that no row count would reveal, because the row count would
        look deliberately reduced.
        """
        df = spark.createDataFrame(
            [
                pos_row("POS-1", txn_id="TXN-1", sku="SKU-1001", gross=7.50),
                pos_row("POS-2", txn_id="TXN-1", sku="SKU-2001", gross=13.00),
                pos_row("POS-3", txn_id="TXN-1", sku="SKU-3001", gross=7.00),
            ],
            POS_SCHEMA,
        )

        out = dedupe_pos_lines(df)

        assert out.count() == 3
        assert out.agg(F.sum("gross_amount_usd")).first()[0] == pytest.approx(27.50)

    def test_breaks_ingest_timestamp_ties_on_source_file(self, spark):
        """Two copies of one batch can share an ingest second.

        Auto Loader stamps ``_ingest_ts`` per micro-batch, so a double-submitted
        batch picked up in a single trigger gets identical timestamps on both
        copies. Ordering on ingest time alone is then non-deterministic, and a
        dedupe whose output changes between runs cannot be reconciled against
        anything.
        """
        shared = datetime(2027, 6, 10, 19, 32)
        df = spark.createDataFrame(
            [
                pos_row("POS-1", gross=7.50, ingest_ts=shared, source_file="batch-a.json"),
                pos_row("POS-1", gross=9.75, ingest_ts=shared, source_file="batch-b.json"),
            ],
            POS_SCHEMA,
        )

        first = dedupe_pos_lines(df).collect()
        second = dedupe_pos_lines(df).collect()

        assert len(first) == 1
        assert first[0]["_source_file"] == "batch-b.json"
        assert first[0]["gross_amount_usd"] == pytest.approx(9.75)
        assert [r.asDict() for r in first] == [r.asDict() for r in second]

    def test_null_ingest_timestamp_never_outranks_a_stamped_row(self, spark):
        df = spark.createDataFrame(
            [
                pos_row("POS-1", gross=7.50, ingest_ts=None, source_file="batch-z.json"),
                pos_row("POS-1", gross=9.75, ingest_ts=datetime(2027, 6, 10, 19, 32)),
            ],
            POS_SCHEMA,
        )

        out = dedupe_pos_lines(df).collect()

        assert len(out) == 1
        assert out[0]["gross_amount_usd"] == pytest.approx(9.75)

    def test_null_keys_are_retained_individually(self, spark):
        """Null-keyed rows are not a group, so they are not collapsed into one.

        ``NULL != NULL``, so there is no key to deduplicate on. Letting the rank
        filter treat them as one partition would keep one row and drop the rest
        — a silent data loss in the one case where the pipeline has already lost
        track of what the row is.
        """
        df = spark.createDataFrame(
            [
                pos_row(None, gross=7.50, source_file="batch-a.json"),
                pos_row(None, gross=13.00, source_file="batch-b.json"),
                pos_row("POS-1", gross=9.75),
            ],
            POS_SCHEMA,
        )

        out = dedupe_pos_lines(df)

        assert out.count() == 3
        assert out.filter("txn_line_id IS NULL").count() == 2

    def test_passes_through_input_with_no_duplicates(self, spark):
        df = spark.createDataFrame(
            [pos_row("POS-1"), pos_row("POS-2"), pos_row("POS-3")],
            POS_SCHEMA,
        )

        out = dedupe_pos_lines(df)

        assert out.count() == 3
        assert out.columns == df.columns

    def test_rejects_input_missing_the_audit_column(self, spark):
        """A POS frame with no ``_ingest_ts`` cannot be deduplicated correctly.

        It can be deduplicated *incorrectly* — pick any row per key — which is
        why this raises instead of falling back. A silent arbitrary choice here
        would resolve corrections at random.
        """
        df = spark.createDataFrame([], "txn_line_id string, gross_amount_usd double")

        with pytest.raises(ValueError, match="_ingest_ts"):
            dedupe_pos_lines(df)


class TestPosDuplicateCounts:
    def test_reports_arrival_counts_for_repeated_keys_only(self, spark):
        df = spark.createDataFrame(
            [
                pos_row("POS-1", ingest_ts=datetime(2027, 6, 10, 19, 32)),
                pos_row("POS-1", ingest_ts=datetime(2027, 6, 10, 19, 41)),
                pos_row("POS-1", ingest_ts=datetime(2027, 6, 10, 19, 55)),
                pos_row("POS-2", ingest_ts=datetime(2027, 6, 10, 19, 32)),
                pos_row(None),
            ],
            POS_SCHEMA,
        )

        out = {r["txn_line_id"]: r["arrival_count"] for r in pos_duplicate_counts(df).collect()}

        assert out == {"POS-1": 3}


# --------------------------------------------------------------------------- #
# Silver — game assignment by event window
# --------------------------------------------------------------------------- #


class TestAssignGameByEventWindow:
    def test_post_midnight_sale_belongs_to_the_night_game(self, spark, games):
        """The headline case: event window, not calendar date.

        The sale rings up at 00:05 on 6/11, five minutes before H01's window
        closes. Its calendar date is H02's game date, and the terminal — whose
        local date has also rolled over — stamped H02 on the row. Both agree,
        and both are wrong.
        """
        txn_ts = datetime(2027, 6, 11, 0, 5)
        df = spark.createDataFrame(
            [pos_row("POS-1", game_id="LVK2027-H02", txn_ts=txn_ts, gross=13.00)],
            POS_SCHEMA,
        )

        out = assign_game_by_event_window(df, games).collect()

        assert len(out) == 1
        row = out[0]
        assert row["game_id"] == "LVK2027-H01"
        assert row["game_date"] == H01_DATE
        # What the two wrong answers would have been. Asserted explicitly so the
        # test documents the bug it prevents rather than just the behaviour.
        assert txn_ts.date() == H02_DATE
        assert row["source_game_id"] == "LVK2027-H02"
        assert row["is_game_reassigned"] is True
        assert row["is_outside_event_window"] is False

    def test_assignment_ignores_arrival_time(self, spark, games):
        """An offline stand's backfill is still that game's revenue.

        The basket was rung up mid-game and uploaded three days later when the
        stand came back on the network. Lateness is a property of the network,
        not of the sale — so ``_ingest_ts`` must not enter the assignment at all.
        """
        df = spark.createDataFrame(
            [
                pos_row(
                    "POS-1",
                    txn_ts=datetime(2027, 6, 10, 19, 30),
                    ingest_ts=datetime(2027, 6, 13, 9, 15),
                    gross=16.00,
                )
            ],
            POS_SCHEMA,
        )

        out = assign_game_by_event_window(df, games).collect()

        assert out[0]["game_id"] == "LVK2027-H01"
        assert out[0]["game_date"] == H01_DATE

    @pytest.mark.parametrize(
        ("label", "txn_ts", "expected"),
        [
            (
                "one minute inside the pre-gates window",
                datetime(2027, 6, 10, 16, 36),
                "LVK2027-H01",
            ),
            ("exactly at the window open", datetime(2027, 6, 10, 16, 35), "LVK2027-H01"),
            ("one minute before the window open", datetime(2027, 6, 10, 16, 34), None),
            ("mid-game", datetime(2027, 6, 10, 20, 30), "LVK2027-H01"),
            ("exactly at the window close", datetime(2027, 6, 11, 0, 10), "LVK2027-H01"),
            ("one minute after the window close", datetime(2027, 6, 11, 0, 11), None),
            ("next game's pre-gates window", datetime(2027, 6, 11, 17, 0), "LVK2027-H02"),
            ("day game, same calendar date", datetime(2027, 6, 12, 14, 0), "LVK2027-H03"),
        ],
    )
    def test_window_boundaries_are_closed(self, spark, games, label, txn_ts, expected):
        """The window is inclusive at both ends, and nothing leaks between games.

        The gap between H01's close (00:10 on 6/11) and H02's open (16:35 on
        6/11) is unassigned on purpose. A sale in that gap did not happen at a
        game, and stretching a window to swallow it would attribute concourse
        revenue to a date the club was on the road.
        """
        df = spark.createDataFrame([pos_row("POS-1", txn_ts=txn_ts)], POS_SCHEMA)

        out = assign_game_by_event_window(df, games).collect()

        assert len(out) == 1, label
        assert out[0]["game_id"] == expected, label

    def test_pre_gates_clock_skew_is_left_unassigned(self, spark, games):
        """A miscommissioned terminal's timestamp is a defect, not a game.

        09:00 is hours before gates open. Forcing it onto the nearest game would
        convert a detectable clock fault into silently misattributed money; the
        null plus the flag is what lets M6 count these and name the terminal.
        """
        df = spark.createDataFrame(
            [pos_row("POS-1", txn_ts=datetime(2027, 6, 10, 9, 0), gross=11.00)],
            POS_SCHEMA,
        )

        out = assign_game_by_event_window(df, games).collect()

        assert out[0]["game_id"] is None
        assert out[0]["game_date"] is None
        assert out[0]["is_outside_event_window"] is True
        assert out[0]["is_game_reassigned"] is False
        assert out[0]["source_game_id"] == "LVK2027-H01"

    def test_never_fans_out_a_transaction(self, spark, games):
        """One row in, one row out — even when windows overlap.

        A rain-delayed game can run long enough for its closeout window to reach
        the next date's pre-gates window. A range join would then emit the line
        twice and double its revenue in gold, which is the specific reason this
        is asserted on row count rather than left to the shape of the schedule.
        """
        overlapping = spark.createDataFrame(
            [
                GAME_ROWS[0],
                (
                    "LVK2027-H01B",  # second game of a doubleheader
                    H01_DATE,
                    datetime(2027, 6, 10, 20, 0),
                    datetime(2027, 6, 10, 22, 40),
                    datetime(2027, 6, 11, 1, 30),
                    900,
                    1000,
                ),
            ],
            GAMES_SCHEMA,
        )
        df = spark.createDataFrame(
            [
                pos_row("POS-1", txn_ts=datetime(2027, 6, 10, 19, 10)),
                pos_row("POS-2", txn_ts=datetime(2027, 6, 10, 23, 30)),
            ],
            POS_SCHEMA,
        )

        out = assign_game_by_event_window(df, overlapping).collect()
        assigned = {r["txn_line_id"]: r["game_id"] for r in out}

        assert len(out) == 2
        # Nearest first pitch wins: 19:10 is five minutes after H01's, 23:30 is
        # fifty minutes after H01B's.
        assert assigned == {"POS-1": "LVK2027-H01", "POS-2": "LVK2027-H01B"}

    def test_duplicate_line_keys_collapse_to_the_same_copy_dedupe_would_keep(
        self, spark, games
    ):
        """The precondition, pinned: unique on ``txn_line_id``.

        Fan-out control partitions on the line key, so a caller who skips
        ``dedupe_pos_lines`` gets their duplicates collapsed here as a side
        effect. That is survivable only because the tie-break makes the survivor
        the latest arrival — the same copy dedupe would have chosen. If the two
        functions disagreed about which copy is authoritative, a correction
        carried by a re-submission would be kept or lost depending on which
        order the pipeline happened to run them in.
        """
        duplicated = spark.createDataFrame(
            [
                pos_row(
                    "POS-1",
                    quantity=2,
                    gross=15.00,
                    ingest_ts=datetime(2027, 6, 10, 19, 32),
                    source_file="batch-a.json",
                ),
                pos_row(
                    "POS-1",
                    quantity=1,
                    gross=7.50,
                    ingest_ts=datetime(2027, 6, 10, 19, 58),
                    source_file="batch-a-retry.json",
                ),
            ],
            POS_SCHEMA,
        )

        direct = assign_game_by_event_window(duplicated, games).collect()
        after_dedupe = assign_game_by_event_window(
            dedupe_pos_lines(duplicated), games
        ).collect()

        assert len(direct) == 1
        assert direct[0]["gross_amount_usd"] == pytest.approx(7.50)
        assert direct[0]["_source_file"] == "batch-a-retry.json"
        assert [r.asDict() for r in direct] == [r.asDict() for r in after_dedupe]

    def test_preserves_input_columns_and_row_count(self, spark, games):
        df = spark.createDataFrame(
            [
                pos_row("POS-1", txn_ts=datetime(2027, 6, 10, 19, 30)),
                pos_row("POS-2", txn_ts=datetime(2027, 6, 11, 19, 30)),
                pos_row("POS-3", txn_ts=datetime(2027, 6, 10, 9, 0)),
            ],
            POS_SCHEMA,
        )

        out = assign_game_by_event_window(df, games)

        assert out.count() == 3
        for column in ("txn_line_id", "txn_id", "sku", "gross_amount_usd", "_ingest_ts"):
            assert column in out.columns
        for column in ("source_game_id", "game_id", "game_date", "is_outside_event_window"):
            assert column in out.columns

    def test_rejects_a_game_dimension_without_window_columns(self, spark):
        df = spark.createDataFrame([pos_row("POS-1")], POS_SCHEMA)
        thin_games = spark.createDataFrame([], "game_id string, game_date date")

        with pytest.raises(ValueError, match="gates_open_ts"):
            assign_game_by_event_window(df, thin_games)


# --------------------------------------------------------------------------- #
# Silver — attendance versus scans
# --------------------------------------------------------------------------- #


class TestReconcileAttendanceVsScans:
    def test_matching_counts_reconcile(self, spark, games):
        scans = spark.createDataFrame(scan_rows("LVK2027-H01", 1000), SCAN_SCHEMA)

        out = {
            r["game_id"]: r
            for r in reconcile_attendance_vs_scans(scans, games).collect()
        }

        row = out["LVK2027-H01"]
        assert row["reported_attendance"] == 1000
        assert row["scanned_admissions"] == 1000
        assert row["scan_variance"] == 0
        assert row["scan_variance_pct"] == pytest.approx(0.0)
        assert row["is_within_tolerance"] is True
        assert row["reconciliation_status"] == "MATCHED"

    def test_re_uploaded_scans_are_counted_once(self, spark, games):
        """Handheld bulk uploads re-send rows they already sent.

        ``COUNT(*)`` would report 1500 admissions against 1000 reported and
        flag the game as over-scanned by 50% — inflating exactly the gates whose
        connectivity made their numbers suspect in the first place. Counting
        distinct ``scan_id`` is what makes the variance mean something.
        """
        rows = scan_rows("LVK2027-H01", 1000)
        scans = spark.createDataFrame(rows + rows[:500], SCAN_SCHEMA)

        row = (
            reconcile_attendance_vs_scans(scans, games)
            .filter("game_id = 'LVK2027-H01'")
            .first()
        )

        assert scans.count() == 1500
        assert row["scanned_admissions"] == 1000
        assert row["reconciliation_status"] == "MATCHED"

    def test_refused_scans_are_not_admissions(self, spark, games):
        """A refused scan is a person who did not get in.

        DUPLICATE, INVALID and UNKNOWN_CREDENTIAL are attempts at the gate. They
        belong in the scan table and not in an attendance count — counting them
        is the standard way to overstate attendance by a percent or two, which is
        roughly the size of the tolerance this report is checking against.
        """
        scans = spark.createDataFrame(
            scan_rows("LVK2027-H01", 1000)
            + scan_rows("LVK2027-H01", 20, result="DUPLICATE", first=5000)
            + scan_rows("LVK2027-H01", 15, result="INVALID", first=6000)
            + scan_rows("LVK2027-H01", 10, result="UNKNOWN_CREDENTIAL", first=7000),
            SCAN_SCHEMA,
        )

        row = (
            reconcile_attendance_vs_scans(scans, games)
            .filter("game_id = 'LVK2027-H01'")
            .first()
        )

        assert row["scanned_admissions"] == 1000
        assert row["reconciliation_status"] == "MATCHED"

    @pytest.mark.parametrize(
        ("scanned", "expected_status", "expected_pct"),
        [
            (1000, "MATCHED", 0.0),
            (985, "MATCHED", -1.5),  # inside the 2% tolerance
            (1015, "MATCHED", 1.5),
            (960, "UNDER_SCANNED", -4.0),
            (1040, "OVER_SCANNED", 4.0),
        ],
    )
    def test_variance_classification(
        self, spark, games, scanned, expected_status, expected_pct
    ):
        scans = spark.createDataFrame(scan_rows("LVK2027-H01", scanned), SCAN_SCHEMA)

        row = (
            reconcile_attendance_vs_scans(scans, games)
            .filter("game_id = 'LVK2027-H01'")
            .first()
        )

        assert row["scan_variance"] == scanned - 1000
        assert row["scan_variance_pct"] == pytest.approx(expected_pct)
        assert row["reconciliation_status"] == expected_status

    def test_a_game_with_no_scans_still_appears(self, spark, games):
        """The report must not drop the games it cannot reconcile.

        A gate controller that never uploaded is the most serious case this
        report exists to catch, and an inner join would make it the one case the
        report cannot show. Every game in the dimension gets a row.
        """
        scans = spark.createDataFrame(scan_rows("LVK2027-H01", 1000), SCAN_SCHEMA)

        out = {
            r["game_id"]: r
            for r in reconcile_attendance_vs_scans(scans, games).collect()
        }

        assert set(out) == {"LVK2027-H01", "LVK2027-H02", "LVK2027-H03"}
        assert out["LVK2027-H02"]["scanned_admissions"] == 0
        assert out["LVK2027-H02"]["scan_variance"] == -1000
        assert out["LVK2027-H02"]["reconciliation_status"] == "NO_SCANS"
        assert out["LVK2027-H02"]["is_within_tolerance"] is False

    def test_zero_reported_attendance_does_not_divide_by_zero(self, spark):
        """A percentage of zero attendance is undefined, so it is null.

        Zero would read as a clean reconciliation and a cast to infinity would
        poison every average computed over the column. Null is the honest answer
        and the one SQL aggregates correctly.
        """
        games = spark.createDataFrame(
            [
                (
                    "LVK2027-H99",
                    H01_DATE,
                    datetime(2027, 6, 10, 17, 35),
                    datetime(2027, 6, 10, 19, 5),
                    datetime(2027, 6, 10, 22, 10),
                    0,
                    0,
                )
            ],
            GAMES_SCHEMA,
        )
        scans = spark.createDataFrame(scan_rows("LVK2027-H99", 3), SCAN_SCHEMA)

        row = reconcile_attendance_vs_scans(scans, games).first()

        assert row["reported_attendance"] == 0
        assert row["scanned_admissions"] == 3
        assert row["scan_variance_pct"] is None
        assert row["is_within_tolerance"] is False
        assert row["reconciliation_status"] == "NO_REPORTED_ATTENDANCE"

    def test_scans_for_an_unknown_game_do_not_create_a_row(self, spark, games):
        """The dimension defines the report's grain.

        A scan carrying a game id that is not in the schedule is a referential
        problem for the quality layer to raise. Letting it invent a row here
        would mean an attendance report containing games that do not exist.
        """
        scans = spark.createDataFrame(
            scan_rows("LVK2027-H01", 1000) + scan_rows("LVK2099-H01", 5),
            SCAN_SCHEMA,
        )

        out = reconcile_attendance_vs_scans(scans, games).collect()

        assert {r["game_id"] for r in out} == {
            "LVK2027-H01",
            "LVK2027-H02",
            "LVK2027-H03",
        }

    def test_tolerance_is_configurable(self, spark, games):
        scans = spark.createDataFrame(scan_rows("LVK2027-H01", 960), SCAN_SCHEMA)

        strict = (
            reconcile_attendance_vs_scans(scans, games, tolerance_pct=2.0)
            .filter("game_id = 'LVK2027-H01'")
            .first()
        )
        loose = (
            reconcile_attendance_vs_scans(scans, games, tolerance_pct=5.0)
            .filter("game_id = 'LVK2027-H01'")
            .first()
        )

        assert strict["reconciliation_status"] == "UNDER_SCANNED"
        assert loose["reconciliation_status"] == "MATCHED"


# --------------------------------------------------------------------------- #
# Gold — per-cap concession spend
# --------------------------------------------------------------------------- #


class TestConcessionPerCapByGame:
    def test_per_cap_is_revenue_over_turnstile_attendance(self, spark, games):
        """Hand-checkable arithmetic: 27.50 over 1000 attendees.

        Food 7.50 + alcohol 13.00 + non-alcoholic 7.00 = 27.50. Attendance is
        1000 turnstile (not the 1120 tickets sold), so per-cap is 0.0275.
        """
        pos = spark.createDataFrame(
            [
                pos_row("POS-1", txn_id="TXN-1", category="FOOD", gross=7.50),
                pos_row("POS-2", txn_id="TXN-1", category="ALCOHOL", gross=13.00),
                pos_row("POS-3", txn_id="TXN-2", category="NA_BEVERAGE", gross=7.00),
            ],
            POS_SCHEMA,
        )

        row = (
            concession_per_cap_by_game(pos, games)
            .filter("game_id = 'LVK2027-H01'")
            .first()
        )

        assert row["concession_revenue_usd"] == pytest.approx(27.50)
        assert row["attendance"] == 1000
        assert row["per_cap_usd"] == pytest.approx(0.0275)
        assert row["basket_count"] == 2
        assert row["baskets_per_cap"] == pytest.approx(0.002)
        assert row["game_date"] == H01_DATE

    def test_merchandise_is_excluded(self, spark, games):
        """A $42 replica cap is not concession spend.

        Merch is a near-zero-conversion souvenir purchase. Leaving it in makes
        per-cap jump on giveaway nights for a reason that has nothing to do with
        food and beverage operations — the operation per-cap is meant to measure.
        """
        pos = spark.createDataFrame(
            [
                pos_row("POS-1", category="FOOD", gross=7.50),
                pos_row("POS-2", category="MERCH", sku="SKU-4001", gross=42.00),
            ],
            POS_SCHEMA,
        )

        row = (
            concession_per_cap_by_game(pos, games)
            .filter("game_id = 'LVK2027-H01'")
            .first()
        )

        assert row["concession_revenue_usd"] == pytest.approx(7.50)
        assert row["per_cap_usd"] == pytest.approx(0.0075)

    def test_unassigned_lines_are_excluded_not_spread(self, spark, games):
        """Revenue with no game is dropped from the numerator, not allocated.

        These are the clock-skew rows the silver assignment flagged. Spreading
        them across games would smear a terminal fault over the whole season and
        make it unfindable; attributing them to the nearest game would move real
        money onto the wrong P&L.
        """
        pos = spark.createDataFrame(
            [
                pos_row("POS-1", game_id="LVK2027-H01", category="FOOD", gross=7.50),
                pos_row("POS-2", game_id=None, category="FOOD", gross=100.00),
            ],
            POS_SCHEMA,
        )

        out = concession_per_cap_by_game(pos, games)
        total = out.agg(F.sum("concession_revenue_usd")).first()[0]

        assert total == pytest.approx(7.50)
        assert out.count() == 3

    def test_a_game_with_no_sales_reports_zero(self, spark, games):
        pos = spark.createDataFrame(
            [pos_row("POS-1", game_id="LVK2027-H01", gross=7.50)], POS_SCHEMA
        )

        out = {
            r["game_id"]: r for r in concession_per_cap_by_game(pos, games).collect()
        }

        assert set(out) == {"LVK2027-H01", "LVK2027-H02", "LVK2027-H03"}
        assert out["LVK2027-H02"]["concession_revenue_usd"] == pytest.approx(0.0)
        assert out["LVK2027-H02"]["basket_count"] == 0
        assert out["LVK2027-H02"]["items_sold"] == 0
        assert out["LVK2027-H02"]["per_cap_usd"] == pytest.approx(0.0)

    def test_zero_attendance_yields_a_null_per_cap(self, spark):
        """Null, not zero, so season averages are not dragged down by a non-game.

        ``AVG`` skips nulls and counts zeros. A cancelled date reporting a
        per-cap of 0.00 would quietly pull the season figure toward zero in
        proportion to how many dates were cancelled.
        """
        games = spark.createDataFrame(
            [
                (
                    "LVK2027-H99",
                    H01_DATE,
                    datetime(2027, 6, 10, 17, 35),
                    datetime(2027, 6, 10, 19, 5),
                    datetime(2027, 6, 10, 22, 10),
                    0,
                    0,
                )
            ],
            GAMES_SCHEMA,
        )
        pos = spark.createDataFrame(
            [pos_row("POS-1", game_id="LVK2027-H99", gross=7.50)], POS_SCHEMA
        )

        row = concession_per_cap_by_game(pos, games).first()

        assert row["concession_revenue_usd"] == pytest.approx(7.50)
        assert row["attendance"] == 0
        assert row["per_cap_usd"] is None
        assert row["baskets_per_cap"] is None

    def test_items_sold_sums_quantity(self, spark, games):
        pos = spark.createDataFrame(
            [
                pos_row("POS-1", txn_id="TXN-1", quantity=2, gross=15.00),
                pos_row("POS-2", txn_id="TXN-1", quantity=3, gross=21.00),
            ],
            POS_SCHEMA,
        )

        row = (
            concession_per_cap_by_game(pos, games)
            .filter("game_id = 'LVK2027-H01'")
            .first()
        )

        assert row["items_sold"] == 5
        assert row["basket_count"] == 1

    def test_rejects_pos_input_without_a_category(self, spark, games):
        pos = spark.createDataFrame([], "game_id string, gross_amount_usd double")

        with pytest.raises(ValueError, match="category"):
            concession_per_cap_by_game(pos, games)


# --------------------------------------------------------------------------- #
# The layers composed — the order matters, in both directions
# --------------------------------------------------------------------------- #


class TestLayersComposed:
    def test_dedupe_then_assign_then_per_cap(self, spark, games):
        """The full M3 path on bronze carrying both defects at once.

        Bronze holds a re-submitted batch (POS-1 twice) and a post-midnight sale
        the terminal stamped with the next game. Run in order, the answer is
        exact: H01 earns 7.50 + 13.00 = 20.50 over 1000 attendees, and H02 earns
        nothing.

        The assertion at the end is the point of the test: what summing bronze
        directly would have reported. The retry inflates H01 and the
        terminal-stamped beer sits on H02 — each defect wrong on its own, and
        wrong in a way that still looks like a plausible number.
        """
        bronze = spark.createDataFrame(
            [
                pos_row(
                    "POS-1",
                    txn_id="TXN-1",
                    category="FOOD",
                    gross=7.50,
                    ingest_ts=datetime(2027, 6, 10, 19, 32),
                    source_file="batch-a.json",
                ),
                pos_row(
                    "POS-1",
                    txn_id="TXN-1",
                    category="FOOD",
                    gross=7.50,
                    ingest_ts=datetime(2027, 6, 10, 19, 58),
                    source_file="batch-a-retry.json",
                ),
                pos_row(
                    "POS-2",
                    txn_id="TXN-2",
                    game_id="LVK2027-H02",
                    category="ALCOHOL",
                    gross=13.00,
                    txn_ts=datetime(2027, 6, 11, 0, 5),
                    ingest_ts=datetime(2027, 6, 11, 0, 9),
                ),
            ],
            POS_SCHEMA,
        )

        per_cap = {
            r["game_id"]: r
            for r in concession_per_cap_by_game(
                assign_game_by_event_window(dedupe_pos_lines(bronze), games), games
            ).collect()
        }

        assert per_cap["LVK2027-H01"]["concession_revenue_usd"] == pytest.approx(20.50)
        assert per_cap["LVK2027-H01"]["per_cap_usd"] == pytest.approx(0.0205)
        assert per_cap["LVK2027-H01"]["basket_count"] == 2
        assert per_cap["LVK2027-H02"]["concession_revenue_usd"] == pytest.approx(0.0)

        # What summing bronze directly reports, and what each defect costs:
        # H01 is overstated by the duplicate hot dog and understated by the beer
        # that was moved to H02 by the terminal's own date. Neither error is
        # visible in the output — both numbers are plausible.
        naive = {
            r["game_id"]: r["revenue"]
            for r in bronze.groupBy("game_id")
            .agg(F.sum("gross_amount_usd").alias("revenue"))
            .collect()
        }
        assert naive == pytest.approx({"LVK2027-H01": 15.00, "LVK2027-H02": 13.00})

    def test_reconciliation_and_per_cap_agree_on_the_game_grain(self, spark, games):
        """Both reports are keyed by the dimension, so they join one-to-one.

        Per-cap without the reconciliation beside it is a number with no error
        bar: a game whose scanners under-counted shows an inflated per-cap for a
        denominator reason, not a concessions reason. The two tables are only
        usable together if they share a grain, so that is asserted.
        """
        scans = spark.createDataFrame(scan_rows("LVK2027-H01", 1000), SCAN_SCHEMA)
        pos = spark.createDataFrame([pos_row("POS-1", gross=7.50)], POS_SCHEMA)

        recon = reconcile_attendance_vs_scans(scans, games)
        per_cap = concession_per_cap_by_game(pos, games)
        joined = recon.join(per_cap, on="game_id", how="inner")

        assert recon.count() == 3
        assert per_cap.count() == 3
        assert joined.count() == 3
        assert recon.select("game_id").distinct().count() == 3


# --------------------------------------------------------------------------- #
# The adapter, and the boundary it exists to hold
# --------------------------------------------------------------------------- #


class TestTableIO:
    @pytest.mark.parametrize(
        ("catalog", "schema", "table", "expected"),
        [
            ("kings_dev", "ops", "br_pos_line", "kings_dev.ops.br_pos_line"),
            (None, None, "br_pos_line", "br_pos_line"),
            (None, "ops", "br_pos_line", "ops.br_pos_line"),
            # Already qualified: returned untouched rather than prefixed again.
            ("kings_dev", "ops", "kings_prd.ops.games", "kings_prd.ops.games"),
        ],
    )
    def test_qualify(self, spark, catalog, schema, table, expected):
        io = TableIO(spark, catalog=catalog, schema=schema)

        assert io.qualify(table) == expected

    def test_read_resolves_an_unqualified_name_locally(self, spark, games):
        """The adapter works with no catalog, which is why the tests need no workspace."""
        games.createOrReplaceTempView("games_under_test")
        io = TableIO(spark)

        assert io.read("games_under_test").count() == 3


class TestWidgetValues:
    def test_defaults_apply_when_dbutils_is_absent(self):
        defaults = {"catalog": "kings_dev", "schema": "ops"}

        assert widget_values(None, defaults) == defaults

    def test_defaults_are_copied_not_aliased(self):
        """A caller mutating the result must not rewrite the notebook's defaults."""
        defaults = {"catalog": "kings_dev"}

        resolved = widget_values(None, defaults)
        resolved["catalog"] = "kings_prd"

        assert defaults == {"catalog": "kings_dev"}

    def test_widget_values_override_defaults(self):
        class FakeWidgets:
            def get(self, name):
                return {"catalog": "kings_prd", "schema": ""}[name]

        class FakeDbutils:
            widgets = FakeWidgets()

        resolved = widget_values(FakeDbutils(), {"catalog": "kings_dev", "schema": "ops"})

        # An empty widget is unset, not an empty catalog name.
        assert resolved == {"catalog": "kings_prd", "schema": "ops"}

    def test_an_undeclared_widget_falls_back(self):
        class FakeWidgets:
            def get(self, name):
                raise Exception(f"No such widget: {name}")

        class FakeDbutils:
            widgets = FakeWidgets()

        assert widget_values(FakeDbutils(), {"catalog": "kings_dev"}) == {"catalog": "kings_dev"}


class TestTransformLayerIsPlatformFree:
    """The structural property the whole module depends on.

    These tests fail the moment someone reaches for ``dbutils`` or
    ``saveAsTable`` inside a transform. That is not a style violation — it is the
    change that makes the logic untestable without a workspace and sends it back
    into a notebook cell. Asserting it here is cheaper than rediscovering it when
    CI needs a cluster.
    """

    TRANSFORM_MODULES = ("bronze.py", "silver.py", "gold.py")
    PLATFORM_TOKENS = ("dbutils", "saveAsTable", "spark.read", "display(", "databricks")

    @pytest.mark.parametrize("module", TRANSFORM_MODULES)
    def test_no_platform_calls_in_transform_modules(self, module):
        source = (REPO_ROOT / "src" / "kings_ops" / "transforms" / module).read_text()

        found = [token for token in self.PLATFORM_TOKENS if token in source]

        assert found == [], f"{module} reaches for the platform: {found}"

    @pytest.mark.parametrize("module", TRANSFORM_MODULES)
    def test_transforms_return_dataframes_not_tables(self, module):
        """Every public function takes a DataFrame and returns one.

        Checked on the signature rather than by calling: a transform that writes
        a table instead of returning a frame cannot be composed, and the tests
        above compose them three deep.
        """
        tree = ast.parse((REPO_ROOT / "src" / "kings_ops" / "transforms" / module).read_text())
        public = [
            node
            for node in tree.body
            if isinstance(node, ast.FunctionDef) and not node.name.startswith("_")
        ]

        assert public, f"{module} defines no public transform"
        for func in public:
            returns = ast.unparse(func.returns) if func.returns else None
            assert returns == "DataFrame", f"{func.name} returns {returns}"

    def test_adapter_does_not_import_pyspark_at_module_scope(self):
        """The adapter is importable on a machine with no Spark.

        It is the module a notebook imports first, and the one a developer reads
        to find out what the notebook is parameterised by. Needing a JVM to
        import it would defeat both.
        """
        adapter = REPO_ROOT / "src" / "kings_ops" / "transforms" / "adapter.py"
        tree = ast.parse(adapter.read_text())

        imported: set[str] = set()
        for node in tree.body:
            if isinstance(node, ast.Import):
                imported.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module)

        assert not any(name.startswith("pyspark") for name in imported), imported
