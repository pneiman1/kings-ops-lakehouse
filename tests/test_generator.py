"""
Tests for the synthetic ballpark operations fixture in ``data/seed/``.

Three properties are under test, and they are the three the fixture's value rests
on.

**A fixed seed reproduces byte-identical output.** Two full generations into
separate directories are compared byte for byte — CSV, Parquet, and the manifest.
This is the property that makes the committed artifact meaningful at all: without
it, "regenerate and commit" produces a diff every time and nobody can tell an
intended change from noise.

**Every referenced game id exists.** Checked against the committed files rather
than against freshly built frames. The frames prove the builders work; the files
are what a pipeline will actually be pointed at, and the round trip through CSV is
itself somewhere a defect could appear.

**Seeded anomalies are present at expected counts.** Each of the five planted
defects is located the way a pipeline would have to locate it — comparing an
event timestamp against a game start, grouping on a transaction id, looking for a
hole in an arrival curve — and the count is asserted exactly against
:class:`~kingsgen.config.AnomalyPlan`. Nothing in the data is flagged, so these
tests exercise detection rather than a label.

Why the committed bytes themselves are not asserted against a fresh build
-------------------------------------------------------------------------
Tempting, and deliberately not done here. CSV bytes depend on the pandas writer
and the values depend on numpy's ``Generator`` algorithms, and neither is pinned
by this project's dependency ranges. A test comparing committed hashes against a
fresh build would therefore fail on an unrelated ``pip install -U numpy``, with a
"fix" of rewriting six megabytes of committed data — which is how a test gets
deleted rather than fixed. Instead: determinism is proven within a run, the
committed artifact is proven self-consistent and semantically correct, and
``python scripts/generate_seed_data.py --check`` exists for anyone who wants the
exact-byte comparison against the committed manifest on demand.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from kingsgen import (
    DATASETS,
    GAME_KEY,
    GENERATOR_VERSION,
    MANIFEST_NAME,
    SCALE_PROFILES,
    AnomalyPlan,
    SeedConfig,
    build_manifest,
    build_season,
    filename,
    parquet_filename,
    read_manifest,
    sha256,
    stream_rng,
    write_dataset,
    write_manifest,
)
from kingsgen.config import STREAMS
from kingsgen.games import build_games

REPO_ROOT = Path(__file__).resolve().parents[1]
SEED_DIR = REPO_ROOT / "data" / "seed"

FACT_DATASETS = tuple(d for d in DATASETS if d != "games")

# Primary key per dataset. Concessions is absent on purpose: its key is duplicated
# by design, and that duplication has its own test.
PRIMARY_KEYS = {
    "games": "game_id",
    "ticket_scans": "scan_id",
    "staffing_shifts": "shift_id",
    "parking_sessions": "session_id",
    "incident_reports": "incident_id",
}


# --------------------------------------------------------------------------- #
# Fixtures
# --------------------------------------------------------------------------- #


@pytest.fixture(scope="session")
def cfg() -> SeedConfig:
    """The configuration the committed fixture was generated with."""
    return SeedConfig()


@pytest.fixture(scope="session")
def plan(cfg: SeedConfig) -> AnomalyPlan:
    return cfg.anomalies


@pytest.fixture(scope="session")
def manifest() -> dict:
    return read_manifest(SEED_DIR)


def _read_csv(path: Path) -> pd.DataFrame:
    """Read a committed CSV, parsing every ``*_ts`` column as a timestamp.

    Deriving the date columns from the suffix rather than listing them keeps this
    helper from being a second schema that has to be maintained alongside the
    builders.
    """
    if not path.exists():  # pragma: no cover - the next line is the useful failure
        pytest.fail(f"missing seed file {path}; run scripts/generate_seed_data.py")
    header = pd.read_csv(path, nrows=0)
    stamps = [column for column in header.columns if column.endswith("_ts")]
    return pd.read_csv(path, parse_dates=stamps)


@pytest.fixture(scope="session")
def seed() -> dict[str, pd.DataFrame]:
    """The committed CSV copies, which are the checksummed copies."""
    return {dataset: _read_csv(SEED_DIR / filename(dataset)) for dataset in DATASETS}


@pytest.fixture(scope="session")
def games(seed: dict[str, pd.DataFrame]) -> pd.DataFrame:
    return seed["games"]


@pytest.fixture(scope="session")
def twin_runs(tmp_path_factory, cfg: SeedConfig) -> tuple[Path, Path]:
    """Two independent full generations of the same configuration."""
    runs = []
    for label in ("run-a", "run-b"):
        out_dir = tmp_path_factory.mktemp(label)
        frames = build_season(cfg)
        for dataset in DATASETS:
            write_dataset(frames[dataset], dataset, out_dir)
        write_manifest(
            build_manifest(cfg, {d: frames[d] for d in DATASETS}, out_dir), out_dir
        )
        runs.append(out_dir)
    return runs[0], runs[1]


def _window(games: pd.DataFrame) -> pd.DataFrame:
    return games.set_index("game_id")[
        ["gates_open_ts", "scheduled_first_pitch_ts", "final_out_ts", "delay_minutes"]
    ]


def _joined(frame: pd.DataFrame, games: pd.DataFrame) -> pd.DataFrame:
    """Attach each row's game window, so event times can be judged against it."""
    return frame.join(_window(games), on=GAME_KEY)


# --------------------------------------------------------------------------- #
# Determinism
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("dataset", DATASETS)
def test_fixed_seed_reproduces_byte_identical_csv(twin_runs, dataset: str) -> None:
    first, second = twin_runs
    assert (first / filename(dataset)).read_bytes() == (second / filename(dataset)).read_bytes()


@pytest.mark.parametrize("dataset", DATASETS)
def test_fixed_seed_reproduces_byte_identical_parquet(twin_runs, dataset: str) -> None:
    first, second = twin_runs
    assert (first / parquet_filename(dataset)).read_bytes() == (
        second / parquet_filename(dataset)
    ).read_bytes()


def test_manifest_itself_is_byte_identical(twin_runs) -> None:
    """The manifest is the one file most likely to carry a clock reading.

    If a generation timestamp ever creeps into it, every other determinism test
    still passes and this one fails — which is why it is asserted separately
    rather than folded into the dataset loop.
    """
    first, second = twin_runs
    assert (first / MANIFEST_NAME).read_text() == (second / MANIFEST_NAME).read_text()
    assert "generated_at" not in (first / MANIFEST_NAME).read_text()


def test_changing_the_seed_changes_the_data(cfg: SeedConfig) -> None:
    """Proves the seed is actually wired through, not merely accepted.

    Without this, a generator that ignored its seed entirely would pass every
    byte-identity test above perfectly.
    """
    other = SeedConfig(seed=cfg.seed + 1, scale=cfg.scale, anomalies=cfg.anomalies)
    baseline = build_games(cfg)
    assert not build_games(other).equals(baseline)


def test_named_streams_are_independent(cfg: SeedConfig) -> None:
    """Each dataset's stream is reproducible on its own and distinct from the rest.

    This is what lets a change to one builder produce a diff in exactly one file.
    If two streams collided, editing the games builder would silently rewrite
    every dataset in the fixture.
    """
    firsts = {stream: stream_rng(cfg.seed, stream).random() for stream in STREAMS}
    assert len(set(firsts.values())) == len(STREAMS)
    for stream in STREAMS:
        assert stream_rng(cfg.seed, stream).random() == firsts[stream]


# --------------------------------------------------------------------------- #
# The committed artifact
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("dataset", DATASETS)
def test_committed_file_matches_its_manifest_hash(manifest: dict, dataset: str) -> None:
    recorded = manifest["datasets"][dataset]
    assert sha256(SEED_DIR / recorded["csv"]) == recorded["sha256"]


@pytest.mark.parametrize("dataset", DATASETS)
def test_committed_row_counts_and_columns_match_the_manifest(
    manifest: dict, seed: dict[str, pd.DataFrame], dataset: str
) -> None:
    recorded = manifest["datasets"][dataset]
    assert len(seed[dataset]) == recorded["row_count"]
    assert list(seed[dataset].columns) == recorded["columns"]


def test_committed_manifest_matches_the_current_configuration(
    cfg: SeedConfig, plan: AnomalyPlan, manifest: dict, seed: dict[str, pd.DataFrame]
) -> None:
    """Catches a config change that nobody regenerated for.

    This is the drift detector. Retuning ``duplicate_txn_count`` without running
    the generator leaves the code and the committed data disagreeing, and this is
    the test that says so — by name, rather than as six confusing hash failures.
    """
    assert manifest["seed"] == cfg.seed
    assert manifest["scale"] == cfg.scale.name == "small"
    assert manifest["generator_version"] == GENERATOR_VERSION
    assert manifest["seeded_anomalies"] == {
        "late_transactions": plan.late_txn_count,
        "duplicate_transaction_ids": plan.duplicate_txn_count,
        "offline_stand_backfill": plan.offline_backfill_count,
        "offline_stand_id": plan.offline_stand_id,
        "offline_stand_game_index": plan.offline_stand_game_index,
        "null_staff_id_shifts": plan.null_staff_id_rows(len(seed["staffing_shifts"])),
        "rain_delay_game_index": plan.rain_delay_game_index,
        "rain_delay_minutes": plan.rain_delay_minutes,
        "weather_hold_incidents": plan.rain_delay_incident_count,
    }


def test_manifest_is_sorted_json_with_a_trailing_newline() -> None:
    """A fixture committed to git should diff cleanly."""
    text = (SEED_DIR / MANIFEST_NAME).read_text(encoding="utf-8")
    assert text.endswith("\n")
    assert text == json.dumps(json.loads(text), indent=2, sort_keys=True) + "\n"


@pytest.mark.parametrize("dataset", DATASETS)
def test_csv_and_parquet_copies_agree(seed: dict[str, pd.DataFrame], dataset: str) -> None:
    """Both serializations are views of one dataset, not two datasets.

    Only worth asserting because the two writers disagree so easily: a stray
    microsecond on a timestamp survives Parquet and is silently dropped by the
    CSV format string, and a float needing three decimals is rounded by one and
    not the other.
    """
    from_parquet = pd.read_parquet(SEED_DIR / parquet_filename(dataset))
    from_csv = seed[dataset]
    assert list(from_parquet.columns) == list(from_csv.columns)
    assert len(from_parquet) == len(from_csv)
    for column in from_csv.columns:
        expected = from_csv[column]
        actual = from_parquet[column]
        if pd.api.types.is_numeric_dtype(expected) and not pd.api.types.is_bool_dtype(expected):
            pd.testing.assert_series_equal(
                expected.astype("float64"), actual.astype("float64"), check_names=False
            )
        else:
            assert expected.astype("object").tolist() == actual.astype("object").tolist(), (
                f"{dataset}.{column} differs between CSV and Parquet"
            )


# --------------------------------------------------------------------------- #
# Referential integrity
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("dataset", FACT_DATASETS)
def test_every_referenced_game_id_exists(
    seed: dict[str, pd.DataFrame], games: pd.DataFrame, dataset: str
) -> None:
    frame = seed[dataset]
    assert frame[GAME_KEY].notna().all(), f"{dataset} has null {GAME_KEY}"
    orphans = set(frame[GAME_KEY]) - set(games["game_id"])
    assert not orphans, f"{dataset} references games that do not exist: {sorted(orphans)[:5]}"


def test_games_is_eighty_one_distinct_home_dates(cfg: SeedConfig, games: pd.DataFrame) -> None:
    assert len(games) == 81 == cfg.scale.n_games
    assert games["game_id"].is_unique
    assert games["game_date"].is_unique
    assert games["game_date"].is_monotonic_increasing
    dates = pd.to_datetime(games["game_date"])
    assert dates.dt.year.eq(2027).all()
    assert dates.dt.month.between(4, 10).all()


def test_every_scale_profile_keeps_the_full_schedule() -> None:
    """Scale is a volume knob, not a schedule knob.

    A profile that also shrank the schedule would make a test written against
    ``small`` a test of a different season than ``full`` produces.
    """
    assert {profile.n_games for profile in SCALE_PROFILES.values()} == {81}


@pytest.mark.parametrize("dataset,key", sorted(PRIMARY_KEYS.items()))
def test_primary_keys_are_unique(seed: dict[str, pd.DataFrame], dataset: str, key: str) -> None:
    duplicated = seed[dataset][key].duplicated()
    assert not duplicated.any(), f"{dataset}.{key} has {int(duplicated.sum())} duplicates"


def test_high_volume_facts_cover_every_game(
    seed: dict[str, pd.DataFrame], games: pd.DataFrame
) -> None:
    """Incidents are excluded: a quiet night with none filed is a real night."""
    for dataset in ("ticket_scans", "concession_transactions", "staffing_shifts",
                    "parking_sessions"):
        assert seed[dataset][GAME_KEY].nunique() == len(games), f"{dataset} skips a game"


def test_event_timestamps_are_internally_consistent(
    seed: dict[str, pd.DataFrame], games: pd.DataFrame
) -> None:
    """Start precedes end, everywhere a row has both."""
    shifts = seed["staffing_shifts"]
    assert (shifts["scheduled_start_ts"] < shifts["scheduled_end_ts"]).all()
    assert (shifts["clock_in_ts"] < shifts["clock_out_ts"]).all()
    assert (shifts["actual_hours"] > 0).all()

    parking = seed["parking_sessions"]
    assert (parking["exit_ts"] > parking["entry_ts"]).all()
    assert (parking["dwell_minutes"] >= 25).all()

    incidents = _joined(seed["incident_reports"], games)
    assert (incidents["resolved_ts"] >= incidents["reported_ts"]).all()
    assert (incidents["reported_ts"] >= incidents["gates_open_ts"]).all()

    scans = _joined(seed["ticket_scans"], games)
    assert (scans["scan_ts"] >= scans["gates_open_ts"]).all(), "a scan predates gates opening"
    assert (scans["ingested_ts"] >= scans["scan_ts"]).all(), "a scan arrived before it happened"


def test_zero_dollar_parking_sessions_are_not_tendered(
    seed: dict[str, pd.DataFrame],
) -> None:
    """Season plans and the rideshare zone occupy a space and collect nothing.

    Asserted because it is the trap in this dataset: revenue per session computed
    without reference to ``rate_plan`` is wrong by the season-plan share and
    looks entirely plausible.
    """
    parking = seed["parking_sessions"]
    free = parking[parking["amount_usd"] == 0.0]
    assert not free.empty
    assert set(free["payment_method"]) == {"COMP"}
    assert set(parking.loc[parking["rate_plan"] == "SEASON", "amount_usd"]) == {0.0}


# --------------------------------------------------------------------------- #
# Seeded anomaly 1: transactions timestamped before their game
# --------------------------------------------------------------------------- #


def test_late_transactions_predate_their_game_at_the_expected_count(
    seed: dict[str, pd.DataFrame], games: pd.DataFrame, plan: AnomalyPlan
) -> None:
    """Terminal clock skew plus a delayed batch.

    Located the way a pipeline has to locate it: an event timestamp earlier than
    the moment the gates opened cannot be a real in-venue sale, whatever the
    terminal said.
    """
    txns = _joined(seed["concession_transactions"], games)
    skewed = txns[txns["txn_ts"] < txns["gates_open_ts"]]

    assert len(skewed) == plan.late_txn_count

    # Late as well as backdated. Backdating alone is a bad clock that an event-time
    # sanity check catches; late arrival alone is ordinary late data that a
    # watermark handles. Together, neither timestamp can be trusted on its own.
    assert (skewed["ingested_ts"] > skewed["final_out_ts"]).all()

    low, high = plan.late_txn_skew_hours
    skew_hours = (skewed["gates_open_ts"] - skewed["txn_ts"]).dt.total_seconds() / 3600
    assert skew_hours.between(low, high).all()


# --------------------------------------------------------------------------- #
# Seeded anomaly 2: duplicate transaction ids from a POS retry
# --------------------------------------------------------------------------- #


def test_duplicate_transaction_ids_appear_at_the_expected_count(
    seed: dict[str, pd.DataFrame], plan: AnomalyPlan
) -> None:
    """A terminal re-submitting a basket whose acknowledgement it never saw."""
    txns = seed["concession_transactions"]
    assert int(txns["txn_id"].duplicated().sum()) == plan.duplicate_txn_count

    repeated = txns[txns["txn_id"].duplicated(keep=False)]
    assert repeated["txn_id"].nunique() == plan.duplicate_txn_count
    # Every repeat is a true duplicate, not a correction: the money is identical
    # and only the arrival time moved. Dedupe on txn_id is therefore correct, and
    # summing without deduplicating overstates revenue.
    for column in ("game_id", "stand_id", "terminal_id", "txn_ts", "net_amount_usd"):
        assert repeated.groupby("txn_id")[column].nunique().eq(1).all(), column
    assert repeated.groupby("txn_id")["ingested_ts"].nunique().eq(2).all()


def test_the_three_pos_defects_do_not_overlap(
    seed: dict[str, pd.DataFrame], games: pd.DataFrame, plan: AnomalyPlan
) -> None:
    """Each count has to stand alone to be assertable.

    If a backdated row were also duplicated, the pre-gates count would be one
    higher than planned and the failure would read as a mystery rather than as a
    cause. This test is what keeps the other three honest.
    """
    txns = _joined(seed["concession_transactions"], games)
    skewed = set(txns.loc[txns["txn_ts"] < txns["gates_open_ts"], "txn_id"])
    repeated = set(txns.loc[txns["txn_id"].duplicated(keep=False), "txn_id"])
    offline = set(
        txns.loc[
            (txns[GAME_KEY] == games.at[plan.offline_stand_game_index, "game_id"])
            & (txns["stand_id"] == plan.offline_stand_id),
            "txn_id",
        ]
    )
    assert not skewed & repeated
    assert not skewed & offline
    assert not repeated & offline


# --------------------------------------------------------------------------- #
# Seeded anomaly 3: a stand offline mid-game that backfills
# --------------------------------------------------------------------------- #


def test_offline_stand_backfills_its_outage_window_in_one_batch(
    seed: dict[str, pd.DataFrame], games: pd.DataFrame, plan: AnomalyPlan
) -> None:
    """The stand kept selling with no network and uploaded the batch after the game.

    The signature worth detecting is the single shared arrival instant: a bulk
    replay does not trickle, which is what separates a backfill from a stand that
    was merely slow to report.
    """
    game_id = games.at[plan.offline_stand_game_index, "game_id"]
    first_pitch = games.at[plan.offline_stand_game_index, "scheduled_first_pitch_ts"]
    final_out = games.at[plan.offline_stand_game_index, "final_out_ts"]
    window_start = first_pitch + pd.Timedelta(minutes=plan.offline_window_start_offset_min)
    window_end = window_start + pd.Timedelta(minutes=plan.offline_window_minutes)

    txns = seed["concession_transactions"]
    stand = txns[(txns[GAME_KEY] == game_id) & (txns["stand_id"] == plan.offline_stand_id)]
    held = stand[stand["txn_ts"].between(window_start, window_end, inclusive="left")]

    assert len(held) == plan.offline_backfill_count
    assert held["ingested_ts"].nunique() == 1, "a bulk replay arrives at one instant"

    upload = held["ingested_ts"].iloc[0]
    assert upload == final_out + pd.Timedelta(minutes=plan.offline_backfill_upload_delay_min)
    assert (upload - held["txn_ts"]).min() >= pd.Timedelta(hours=1)

    # Nothing from this stand reported normally during the outage: from the
    # warehouse's point of view the terminal went silent for 75 minutes.
    assert set(held["txn_id"]) == set(
        stand.loc[stand["ingested_ts"] > final_out, "txn_id"]
    )


def test_the_outage_is_confined_to_one_stand_and_one_game(
    seed: dict[str, pd.DataFrame], games: pd.DataFrame, plan: AnomalyPlan
) -> None:
    """Every other stand reported normally while this one was dark."""
    game_id = games.at[plan.offline_stand_game_index, "game_id"]
    final_out = games.at[plan.offline_stand_game_index, "final_out_ts"]
    txns = seed["concession_transactions"]
    others = txns[(txns[GAME_KEY] == game_id) & (txns["stand_id"] != plan.offline_stand_id)]
    assert not others.empty
    assert (others["ingested_ts"] <= final_out).all()


# --------------------------------------------------------------------------- #
# Seeded anomaly 4: null staff ids on ~2% of shifts
# --------------------------------------------------------------------------- #


def test_null_staff_ids_on_two_percent_of_shifts(
    seed: dict[str, pd.DataFrame], plan: AnomalyPlan
) -> None:
    """Unfilled positions and unscanned badges.

    The rate is asserted as an exact row count, because the generator resolves it
    to one. An assertion on the rate itself would have to carry a tolerance, and a
    tolerance wide enough to be stable is wide enough to hide a regression.
    """
    shifts = seed["staffing_shifts"]
    missing = shifts["staff_id"].isna()

    assert int(missing.sum()) == plan.null_staff_id_rows(len(shifts))
    assert missing.mean() == pytest.approx(plan.null_staff_id_rate, abs=0.001)

    # The shift is still real: role, hours and cost survive, only the person is
    # unknown. This is why an inner join to a staff dimension silently loses 2% of
    # labor cost, and why COUNT(DISTINCT staff_id) is the wrong headcount.
    unattributed = shifts[missing]
    assert unattributed["role"].notna().all()
    assert unattributed["department"].notna().all()
    assert (unattributed["labor_cost_usd"] > 0).all()


# --------------------------------------------------------------------------- #
# Seeded anomaly 5: a rain delay splitting the scan curve
# --------------------------------------------------------------------------- #


def test_exactly_one_game_has_a_weather_delay(
    games: pd.DataFrame, plan: AnomalyPlan
) -> None:
    delayed = games[games["delay_minutes"] > 0]
    assert len(delayed) == 1
    assert delayed.index[0] == plan.rain_delay_game_index
    assert int(delayed["delay_minutes"].iloc[0]) == plan.rain_delay_minutes
    # A hold on a clear night would make the weather column useless for
    # explaining the hold.
    assert delayed["weather_condition"].iloc[0] == "RAIN"
    assert delayed["precip_in"].iloc[0] > 0
    assert (games.loc[games.index != plan.rain_delay_game_index, "delay_minutes"] == 0).all()


def test_the_rain_delay_splits_the_scan_curve(
    seed: dict[str, pd.DataFrame], games: pd.DataFrame, plan: AnomalyPlan
) -> None:
    """A hard-edged hole in one game's arrival curve.

    Not a thinning — no guest is admitted while the tarp is on. The hole is what
    defeats a session-gap heuristic, a peak detector, or any interpolation across
    a missing interval, and it is the reason this game is in the fixture.
    """
    index = plan.rain_delay_game_index
    game_id = games.at[index, "game_id"]
    first_pitch = games.at[index, "scheduled_first_pitch_ts"]
    hold_start = first_pitch + pd.Timedelta(minutes=plan.rain_delay_start_offset_min)
    hold_end = hold_start + pd.Timedelta(minutes=plan.rain_delay_minutes)

    scans = seed["ticket_scans"]
    delayed = scans.loc[scans[GAME_KEY] == game_id, "scan_ts"].sort_values()

    inside = delayed.between(hold_start, hold_end, inclusive="left")
    assert not inside.any(), f"{int(inside.sum())} scans admitted during the hold"

    # Both lobes have to exist, or this is a late start rather than a split.
    assert (delayed < hold_start).sum() > 0
    assert (delayed >= hold_end).sum() > 0

    gap = delayed.diff().max()
    assert gap >= pd.Timedelta(minutes=plan.rain_delay_minutes)

    # And the gap is unique to this game: every other date's largest inter-scan
    # gap is a fraction of it, which is what makes the anomaly detectable rather
    # than merely present.
    others = scans[scans[GAME_KEY] != game_id]
    worst_elsewhere = others.groupby(GAME_KEY)["scan_ts"].apply(
        lambda column: column.sort_values().diff().max()
    )
    assert worst_elsewhere.max() < pd.Timedelta(minutes=plan.rain_delay_minutes)


def test_weather_hold_incidents_are_filed_only_on_the_delay_game(
    seed: dict[str, pd.DataFrame], games: pd.DataFrame, plan: AnomalyPlan
) -> None:
    """The one place that incident type appears, which is what makes it useful.

    It ties the delay recorded in ``games`` to the gap in the scan curve to rows a
    human actually filed — three separate signals that have to agree.
    """
    index = plan.rain_delay_game_index
    game_id = games.at[index, "game_id"]
    first_pitch = games.at[index, "scheduled_first_pitch_ts"]
    hold_start = first_pitch + pd.Timedelta(minutes=plan.rain_delay_start_offset_min)
    hold_end = hold_start + pd.Timedelta(minutes=plan.rain_delay_minutes)

    incidents = seed["incident_reports"]
    holds = incidents[incidents["incident_type"] == "WEATHER_HOLD"]

    assert len(holds) == plan.rain_delay_incident_count
    assert set(holds[GAME_KEY]) == {game_id}
    assert holds["reported_ts"].between(hold_start, hold_end, inclusive="neither").all()
    assert set(holds["severity"]) == {"HIGH"}
    assert set(holds["location_type"]) == {"FIELD"}


def test_the_delayed_game_runs_long(games: pd.DataFrame, plan: AnomalyPlan) -> None:
    """A hold before first pitch pushes the start and therefore the final out.

    Asserted because the rest of the fixture depends on it: parking dwell times
    and staff clock-outs on that date are anchored to the final out, so if the
    delay did not move it, the knock-on effects would silently not be there.
    """
    row = games.loc[plan.rain_delay_game_index]
    assert row["actual_first_pitch_ts"] > row["scheduled_first_pitch_ts"]
    assert (row["actual_first_pitch_ts"] - row["scheduled_first_pitch_ts"]) == pd.Timedelta(
        minutes=plan.rain_delay_minutes + plan.rain_delay_start_offset_min
    )
    assert row["final_out_ts"] > row["actual_first_pitch_ts"]
