"""
Static reference data for the fabricated Las Vegas Kings ballpark.

Everything here is invented. No league, club, vendor, or venue data is used.

Why this is a module of literals rather than a config file
---------------------------------------------------------
These values are the *shape* of the simulated venue, not a tunable. The traffic
share of a concession stand and the hourly rate of an usher are not things a
caller should be overriding per run — if they change, the generated season
changes meaning, and that belongs in version control with a diff, not in a YAML
file someone edits locally.

Every weight vector in this file sums to 1.0 exactly. That is asserted at import
time (see the bottom of the file) because a weight vector that silently sums to
0.98 produces a dataset that is subtly wrong in a way no test will name.
"""

from __future__ import annotations

from datetime import datetime

import numpy as np

SEASON_YEAR = 2027
OPENING_DAY = datetime(SEASON_YEAR, 4, 5)

# Seats sold are capped by the house; attendance draws clip against this.
HOUSE_CAPACITY = 33_000

# Gates open 90 minutes before first pitch. This number matters more than it
# looks: it is the floor for a legitimate in-venue event timestamp, which makes
# it the detector for the "timestamped before their game" defect.
GATES_OPEN_LEAD_MINUTES = 90

# Clark County combined sales tax on prepared food.
SALES_TAX_RATE = 0.08375

# --------------------------------------------------------------------------- #
# Schedule inputs
# --------------------------------------------------------------------------- #

# Fictional opponents with a draw factor. Draw is the largest controllable driver
# of single-game demand, and it is what inaugural-season novelty decay has to be
# separated from. Names match tools/generate_source_data.py so the two
# generators describe the same imaginary league.
OPPONENTS: tuple[tuple[str, float], ...] = (
    ("Portland Pioneers", 1.34),
    ("Brooklyn Bridges", 1.28),
    ("Austin Armadillos", 1.19),
    ("Charlotte Current", 1.11),
    ("Nashville Notes", 1.08),
    ("Sacramento Sierras", 1.02),
    ("Tucson Thorns", 0.94),
    ("Buffalo Blizzard", 0.88),
    ("Wichita Wheat", 0.82),
    ("Duluth Drift", 0.78),
)

# (promo_code, share, attendance_multiplier)
PROMOTIONS: tuple[tuple[str, float, float], ...] = (
    ("NONE", 0.46, 1.00),
    ("BOBBLEHEAD", 0.09, 1.31),
    ("FIREWORKS", 0.11, 1.24),
    ("DOLLAR_DOG", 0.08, 1.14),
    ("JERSEY_GIVEAWAY", 0.05, 1.29),
    ("KIDS_RUN_BASES", 0.07, 1.09),
    ("HALF_PRICE_TUESDAY", 0.09, 1.12),
    ("COLLEGE_NIGHT", 0.05, 1.06),
)

# Weekdays (Monday=0) a promotion is allowed to run on. Absent means any day.
#
# Without this, the share column alone would schedule half-price Tuesday on a
# Thursday and fireworks on a Wednesday. Masking the shares per game and
# renormalizing means the share column is a *prior* rather than a realized
# season share — an eligible-day-only promo lands more often than its share on
# the days it can run, and never on the days it cannot.
PROMO_WEEKDAYS: dict[str, frozenset[int]] = {
    "FIREWORKS": frozenset({4, 5}),
    "KIDS_RUN_BASES": frozenset({6}),
    "HALF_PRICE_TUESDAY": frozenset({1}),
    "COLLEGE_NIGHT": frozenset({3, 4}),
}

# Promotions that discount the menu rather than the ticket. Concession discount
# rows only appear on these dates, which is why a flat discount rate across the
# season would be the wrong model.
MENU_DISCOUNT_PROMOS: frozenset[str] = frozenset({"DOLLAR_DOG", "HALF_PRICE_TUESDAY"})

# Monday-indexed attendance multiplier. Weekend lift in this market is larger
# than league average because the tourist cohort arrives on a weekend cadence.
DAY_OF_WEEK_FACTOR: tuple[float, ...] = (0.86, 0.90, 0.92, 0.95, 1.08, 1.14, 1.02)

# (condition, share, attendance_multiplier)
WEATHER_CONDITIONS: tuple[tuple[str, float, float], ...] = (
    ("CLEAR", 0.71, 1.00),
    ("PARTLY_CLOUDY", 0.19, 1.00),
    ("CLOUDY", 0.06, 0.98),
    ("WINDY", 0.03, 0.96),
    ("RAIN", 0.01, 0.88),
)

# --------------------------------------------------------------------------- #
# Gates
# --------------------------------------------------------------------------- #

# (gate, share, is_handheld, section_low, section_high)
#
# Handheld gates are the ones that lose connectivity and upload in bulk, so scan
# arrival lateness is correlated with gate rather than independent of it. Most
# streaming examples assume independence; real turnstile fleets do not oblige.
GATES: tuple[tuple[str, float, bool, int, int], ...] = (
    ("HOME_PLATE", 0.31, False, 101, 118),
    ("LEFT_FIELD", 0.19, False, 131, 140),
    ("RIGHT_FIELD", 0.17, False, 119, 130),
    ("CENTER_FIELD", 0.14, True, 141, 148),
    ("SUITE_ENTRY", 0.07, False, 301, 324),
    ("OUTFIELD_A", 0.07, True, 201, 218),
    ("OUTFIELD_B", 0.05, True, 219, 236),
)

# (scan_result, share)
SCAN_RESULTS: tuple[tuple[str, float], ...] = (
    ("ACCEPTED", 0.986),
    ("DUPLICATE", 0.006),
    ("INVALID", 0.005),
    ("UNKNOWN_CREDENTIAL", 0.003),
)

TICKET_MEDIA: tuple[tuple[str, float], ...] = (
    ("MOBILE", 0.83),
    ("PRINT_AT_HOME", 0.09),
    ("CARD", 0.08),
)

# --------------------------------------------------------------------------- #
# Concessions
# --------------------------------------------------------------------------- #

# (stand_id, stand_name, concourse, traffic_share, register_count)
CONCESSION_STANDS: tuple[tuple[str, str, str, float, int], ...] = (
    ("ST-101", "Home Plate Grill", "MAIN", 0.14, 8),
    ("ST-102", "Desert Dogs", "MAIN", 0.12, 6),
    ("ST-103", "Silver State Taqueria", "MAIN", 0.10, 6),
    ("ST-104", "Mesa Brewhouse", "MAIN", 0.11, 7),
    ("ST-105", "Fremont Fry Co.", "MAIN", 0.07, 4),
    ("ST-201", "Upper Deck Dogs", "UPPER", 0.08, 4),
    ("ST-202", "Boulevard Beer", "UPPER", 0.09, 5),
    ("ST-203", "Sunset Sweets", "UPPER", 0.05, 3),
    # ST-204 is the stand the outage scenario takes offline. It is deliberately a
    # mid-sized outfield stand: large enough that losing it is visible in revenue,
    # small enough that the loss does not dominate the season.
    ("ST-204", "Outfield Cantina", "OUTFIELD", 0.07, 4),
    ("ST-205", "Bullpen BBQ", "OUTFIELD", 0.06, 4),
    ("ST-301", "Suite Level Pantry", "SUITE", 0.04, 3),
    ("ST-302", "Club Lounge Bar", "CLUB", 0.07, 5),
)

# (sku, item_name, category, unit_price_usd, attach_weight)
MENU_ITEMS: tuple[tuple[str, str, str, float, float], ...] = (
    ("SKU-1001", "Hot Dog", "FOOD", 7.50, 0.13),
    ("SKU-1002", "Nachos", "FOOD", 11.00, 0.06),
    ("SKU-1003", "Bratwurst", "FOOD", 9.75, 0.04),
    ("SKU-1004", "Street Tacos (3)", "FOOD", 14.00, 0.06),
    ("SKU-1005", "Pretzel", "FOOD", 8.00, 0.05),
    ("SKU-1006", "Chicken Tenders", "FOOD", 15.50, 0.04),
    ("SKU-2001", "Domestic Draft", "ALCOHOL", 13.00, 0.13),
    ("SKU-2002", "Craft Draft", "ALCOHOL", 16.00, 0.08),
    ("SKU-2003", "Seltzer", "ALCOHOL", 14.00, 0.05),
    ("SKU-2004", "Cocktail", "ALCOHOL", 19.00, 0.04),
    ("SKU-3001", "Soda", "NA_BEVERAGE", 7.00, 0.12),
    ("SKU-3002", "Bottled Water", "NA_BEVERAGE", 6.00, 0.10),
    ("SKU-4001", "Replica Cap", "MERCH", 42.00, 0.03),
    ("SKU-4002", "Inaugural Tee", "MERCH", 38.00, 0.04),
    ("SKU-4004", "Program", "MERCH", 12.00, 0.03),
)

TENDER_TYPES: tuple[tuple[str, float], ...] = (
    ("CARD", 0.62),
    ("MOBILE_WALLET", 0.26),
    ("CASH", 0.09),
    ("LOADED_VALUE", 0.03),
)

# Largest basket the simulator will produce. Used to size the vectorized price
# draw, so raising it costs memory rather than correctness.
MAX_BASKET_ITEMS = 8

# --------------------------------------------------------------------------- #
# Staffing
# --------------------------------------------------------------------------- #

# (role, department, share, hourly_rate_usd, start_offset_min, end_offset_min)
#
# Offsets are minutes relative to first pitch. Grounds crew in before anyone,
# cleaning crew out long after everyone — the spread is what makes labor cost
# per game something other than headcount times a flat rate.
STAFF_ROLES: tuple[tuple[str, str, float, float, int, int], ...] = (
    ("USHER", "GUEST_SERVICES", 0.17, 19.50, -150, 215),
    ("TICKET_TAKER", "GUEST_SERVICES", 0.09, 19.00, -120, 60),
    ("SECURITY_GUARD", "SECURITY", 0.13, 24.00, -210, 260),
    ("CONCESSION_CASHIER", "FOOD_BEVERAGE", 0.21, 18.25, -165, 200),
    ("CONCESSION_COOK", "FOOD_BEVERAGE", 0.11, 21.00, -195, 210),
    ("BARTENDER", "FOOD_BEVERAGE", 0.06, 20.00, -165, 195),
    ("CLEANING_CREW", "FACILITIES", 0.10, 17.75, -60, 330),
    ("PARKING_ATTENDANT", "PARKING", 0.07, 18.50, -195, 150),
    ("MEDICAL_EMT", "SAFETY", 0.03, 32.00, -150, 240),
    ("GROUNDS_CREW", "FACILITIES", 0.03, 23.50, -300, 240),
)

ASSIGNMENT_ZONES: tuple[str, ...] = (
    "MAIN_CONCOURSE",
    "UPPER_CONCOURSE",
    "OUTFIELD_CONCOURSE",
    "SUITE_LEVEL",
    "CLUB_LEVEL",
    "GATES",
    "LOTS",
    "FIELD",
)

# Seasonal roster size. Shifts draw from role-partitioned blocks of this pool so
# an EMT is never scheduled as a bartender.
STAFF_POOL_SIZE = 1_400

# Overtime threshold in hours for a single game-day shift.
OVERTIME_HOURS = 8.0

# --------------------------------------------------------------------------- #
# Parking
# --------------------------------------------------------------------------- #

# (lot_id, lot_name, capacity, drive_up_rate_usd, share)
PARKING_LOTS: tuple[tuple[str, str, int, float, float], ...] = (
    ("LOT-A", "Lot A - Premier", 1_800, 45.0, 0.17),
    ("LOT-B", "Lot B - General", 3_400, 30.0, 0.29),
    ("LOT-C", "Lot C - General", 2_900, 30.0, 0.24),
    ("LOT-D", "Lot D - Value Shuttle", 2_200, 18.0, 0.14),
    ("GAR-1", "North Garage", 1_500, 38.0, 0.11),
    ("RS-1", "Rideshare Zone", 400, 0.0, 0.05),
)

VEHICLE_TYPES: tuple[tuple[str, float], ...] = (
    ("SEDAN", 0.44),
    ("SUV", 0.33),
    ("TRUCK", 0.11),
    ("RIDESHARE", 0.09),
    ("OVERSIZE", 0.03),
)

# (rate_plan, share, rate_multiplier). SEASON holders have already paid, so the
# per-session amount is zero while the space is still consumed — a distinction
# that matters to anyone computing parking revenue per car.
PARKING_RATE_PLANS: tuple[tuple[str, float, float], ...] = (
    ("DRIVE_UP", 0.48, 1.00),
    ("PREPAID", 0.27, 0.90),
    ("SEASON", 0.16, 0.00),
    ("ADA", 0.04, 0.50),
    ("RIDESHARE_ZONE", 0.05, 0.00),
)

PARKING_PAYMENT_METHODS: tuple[tuple[str, float], ...] = (
    ("CARD", 0.57),
    ("MOBILE_PASS", 0.28),
    ("CASH", 0.12),
    ("COMP", 0.03),
)

# --------------------------------------------------------------------------- #
# Incidents
# --------------------------------------------------------------------------- #

# (incident_type, share, severity, median_response_minutes, ejection_rate,
#  transport_rate)
INCIDENT_TYPES: tuple[tuple[str, float, str, float, float, float], ...] = (
    ("MEDICAL_ASSIST", 0.17, "HIGH", 5.0, 0.00, 0.21),
    ("GUEST_EJECTION", 0.14, "MEDIUM", 9.0, 1.00, 0.01),
    ("INTOXICATION", 0.13, "MEDIUM", 11.0, 0.46, 0.06),
    ("HEAT_ILLNESS", 0.11, "HIGH", 6.0, 0.00, 0.14),
    ("EQUIPMENT_FAILURE", 0.10, "LOW", 26.0, 0.00, 0.00),
    ("ALTERCATION", 0.09, "HIGH", 5.0, 0.72, 0.09),
    ("SLIP_AND_FALL", 0.08, "MEDIUM", 7.0, 0.00, 0.17),
    ("UNAUTHORIZED_ACCESS", 0.07, "MEDIUM", 8.0, 0.38, 0.00),
    ("PROPERTY_DAMAGE", 0.06, "LOW", 22.0, 0.11, 0.00),
    ("LOST_CHILD", 0.05, "HIGH", 4.0, 0.00, 0.00),
)

# Only ever reported on a game with a weather hold. Kept out of INCIDENT_TYPES so
# it cannot appear on a clear night, which would make the type meaningless.
WEATHER_HOLD_TYPE = "WEATHER_HOLD"

INCIDENT_LOCATION_TYPES: tuple[tuple[str, float], ...] = (
    ("SECTION", 0.38),
    ("CONCOURSE", 0.24),
    ("GATE", 0.12),
    ("RESTROOM", 0.09),
    ("STAND", 0.09),
    ("LOT", 0.08),
)

# Narratives are intentionally bland and contain no names, contact details, or
# anything resembling PII. Free text in operational systems normally does; that
# defect belongs to the guest-services source in tools/generate_source_data.py,
# not here, and duplicating it would give the masking lab two places to fix.
INCIDENT_NARRATIVES: dict[str, tuple[str, ...]] = {
    "MEDICAL_ASSIST": (
        "Guest reported dizziness and was escorted to the first aid station.",
        "First aid responded to a guest with a minor laceration; treated on site.",
    ),
    "GUEST_EJECTION": (
        "Guest removed after repeated warnings regarding standing in the aisle.",
        "Guest ejected for refusing to return to a ticketed seat after three warnings.",
    ),
    "INTOXICATION": (
        "Guest cut off at the stand and escorted to the concourse to wait for a ride.",
        "Service refused on intoxication grounds; guest declined the ride-share voucher.",
    ),
    "HEAT_ILLNESS": (
        "Guest treated for heat exhaustion in an unshaded section during a day game.",
        "Cooling station escort arranged after a guest reported overheating.",
    ),
    "EQUIPMENT_FAILURE": (
        "Register at the stand went unresponsive and was swapped from spare stock.",
        "Concourse escalator taken out of service pending a maintenance inspection.",
    ),
    "ALTERCATION": (
        "Verbal altercation between two parties separated by security; no injuries.",
        "Physical altercation in the concourse; both parties removed from the venue.",
    ),
    "SLIP_AND_FALL": (
        "Guest slipped on a spilled beverage; area cordoned and cleaned.",
        "Guest fell on a stair tread; declined transport after evaluation.",
    ),
    "UNAUTHORIZED_ACCESS": (
        "Guest found in a restricted service corridor and escorted back to the concourse.",
        "Credential-free entry attempt at a service door; access denied.",
    ),
    "PROPERTY_DAMAGE": (
        "Seat back cracked in the outfield reserved section; flagged for repair.",
        "Restroom fixture damaged and taken out of service for the remainder of the game.",
    ),
    "LOST_CHILD": (
        "Separated minor reunited with the party at the guest services desk.",
        "Lost child reported and located in an adjacent section within minutes.",
    ),
    WEATHER_HOLD_TYPE: (
        "Lightning within range; guests directed to covered concourse areas.",
        "Field tarped and gates held during active precipitation.",
        "Weather hold lifted; guests returned to seating areas and gates reopened.",
    ),
}

INCIDENT_STATUSES: tuple[tuple[str, float], ...] = (
    ("RESOLVED", 0.91),
    ("REFERRED", 0.06),
    ("OPEN", 0.03),
)


# --------------------------------------------------------------------------- #
# Derived lookups
# --------------------------------------------------------------------------- #


def weights(table: tuple[tuple, ...], index: int) -> np.ndarray:
    """Normalized probability vector from column ``index`` of a reference table.

    Normalization happens here rather than at the call site so that a hand-edited
    share column that sums to 0.999 still produces a valid distribution — but see
    ``_assert_normalized`` below, which refuses to let it get that far.
    """
    raw = np.array([row[index] for row in table], dtype=float)
    return raw / raw.sum()


def values(table: tuple[tuple, ...], index: int = 0) -> list:
    return [row[index] for row in table]


def staff_roster(pool_size: int = STAFF_POOL_SIZE) -> dict[str, np.ndarray]:
    """Role to staff-id block mapping.

    Deliberately computed without an RNG. Three different datasets name staff ids
    (shifts, POS cashiers, incident reporters) and they run on independent random
    streams; if the roster were drawn, the three would have to agree on draw
    order, which couples them for no reason. Contiguous deterministic blocks give
    every stream the same roster for free.
    """
    roles = values(STAFF_ROLES, 0)
    shares = weights(STAFF_ROLES, 2)
    sizes = np.maximum(1, np.rint(shares * pool_size).astype(np.int64))
    roster: dict[str, np.ndarray] = {}
    start = 1
    for role, size in zip(roles, sizes, strict=True):
        roster[role] = np.array(
            [f"EMP-{n:05d}" for n in range(start, start + int(size))], dtype=object
        )
        start += int(size)
    return roster


def _assert_normalized() -> None:
    """Fail at import time if a share column does not sum to 1.

    A weight vector that sums to 0.98 does not raise anywhere — numpy renormalizes
    and the season comes out quietly skewed. Catching it here costs microseconds
    and turns an unexplainable data shape into an ImportError naming the table.
    """
    checks = (
        ("PROMOTIONS", PROMOTIONS, 1),
        ("WEATHER_CONDITIONS", WEATHER_CONDITIONS, 1),
        ("GATES", GATES, 1),
        ("SCAN_RESULTS", SCAN_RESULTS, 1),
        ("TICKET_MEDIA", TICKET_MEDIA, 1),
        ("CONCESSION_STANDS", CONCESSION_STANDS, 3),
        ("MENU_ITEMS", MENU_ITEMS, 4),
        ("TENDER_TYPES", TENDER_TYPES, 1),
        ("STAFF_ROLES", STAFF_ROLES, 2),
        ("PARKING_LOTS", PARKING_LOTS, 4),
        ("VEHICLE_TYPES", VEHICLE_TYPES, 1),
        ("PARKING_RATE_PLANS", PARKING_RATE_PLANS, 1),
        ("PARKING_PAYMENT_METHODS", PARKING_PAYMENT_METHODS, 1),
        ("INCIDENT_TYPES", INCIDENT_TYPES, 1),
        ("INCIDENT_LOCATION_TYPES", INCIDENT_LOCATION_TYPES, 1),
        ("INCIDENT_STATUSES", INCIDENT_STATUSES, 1),
    )
    for name, table, index in checks:
        total = sum(row[index] for row in table)
        if abs(total - 1.0) > 1e-9:
            raise ImportError(f"reference table {name}: share column sums to {total}, not 1.0")
    missing = set(values(INCIDENT_TYPES, 0)) - set(INCIDENT_NARRATIVES)
    if missing:
        raise ImportError(f"INCIDENT_NARRATIVES missing templates for {sorted(missing)}")


_assert_normalized()
