"""Configuration for the synthetic P2P generator. Real-world figures here are
chosen placeholders, not sourced values, except the amounts (CBU_2025_BANDS), the
banks (banks.csv), the regions and households, and the trips (travel.py)."""

from dataclasses import dataclass
from collections import Counter
import csv
import os

# --- Behavioural session signals --------------------------------------------
DECISION_TIME_MEDIAN_SEC = 40.0       # population median, login -> confirm
DECISION_TIME_CLIENT_SPREAD = 0.35    # how far client medians sit from each other
ATO_TIME_COMPRESS = (0.4, 0.7)        # attacker in a hurry: faster
SECS_LOGIN_FLOOR = 3.0                # physical minimum

# --- Devices ----------------------------------------------------------------
# People own second devices and replace phones: a new one is not fraud.
SECOND_DEVICE_SHARE = 0.25    # people who use a second device at all
SECOND_DEVICE_USE_RATE = 0.15 # share of THEIR transactions sent from it

# --- Second card ------------------------------------------------------------
# Paid on cards at two banks, so card and PINFL keys differ (payee_identity).
SECOND_CARD_SHARE = 0.20      # people who hold a second card
SECOND_CARD_USE_RATE = 0.40   # share of transfers TO them that arrive on it

# --- Kinship (households stand in for MyID-verified relatives) ---------------
# Both non-zero, or is_family_transfer would separate the classes by construction.
FAMILY_PAYEE_SHARE = 0.35     # frequent payees who are relatives
FAMILY_FRAUD_SHARE = 0.10     # eligible fraud legs routed to a relative

# --- Card networks (BIN prefixes) -------------------------------------------
CARD_NETWORKS = {
    "UZCARD": "8600",
    "HUMO": "9860",
}
CARD_LENGTH = 16  # 16-digit PAN with a valid Luhn check digit

# --- Currency & amounts (UZS) -----------------------------------------------
# Clips of the fraud and look-alike amounts; each person also has a usual amount.
AMOUNT_MIN = 1_000
AMOUNT_MAX = 50_000_000

# P2P transfers in 2025 by size, as shares of their number (Central Bank of Uzbekistan,
# Telegram, 20 February 2026): (upper bound, share). The 10,000 floor and the 1 billion
# top are ours. Each person's usual amount is drawn from these bands.
CBU_2025_BANDS = ((1_000_000, 0.461), (5_000_000, 0.168), (10_000_000, 0.086),
                  (50_000_000, 0.183), (100_000_000, 0.054), (200_000_000, 0.032),
                  (500_000_000, 0.014), (1_000_000_000, 0.002))
CBU_AMOUNT_FLOOR = 10_000

# --- Transfer thresholds (UZS) ----------------------------------------------
# A chosen round figure (Regulation 3759 sets no sum). STRUCTURING sits just under it
# (structuring_fraction) and the rule watches it, so that recall is partly built in.
STRUCTURING_THRESHOLD = 10_000_000

# A bank limit, not a regulatory one (DAILY_LIMIT_BREACH).
LIMIT_DAILY = 100_000_000

# --- Geography (Uzbekistan regions) -----------------------------------------
REGIONS = [
    "Tashkent City", "Tashkent Region", "Samarkand", "Bukhara", "Andijan",
    "Fergana", "Namangan", "Kashkadarya", "Surkhandarya", "Navoi",
    "Jizzakh", "Syrdarya", "Khorezm", "Karakalpakstan",
]
# Permanent population on 1 January 2026, thousands (Statistics Agency, stat.uz).
REGION_WEIGHTS = [3178.1, 3160.7, 4379.8, 2107.0, 3521.8, 4223.0, 3190.8, 3717.0,
                  3011.0, 1111.9, 1566.9, 946.3, 2069.2, 2053.2]

# Households by number of members, % (Statistics Agency surveys, 2023-2025): one 3.2,
# two 6.9, three 10.7, four 16.7, five 23.4, six or more 38.0, the last spread over six
# to eight so the mean is about 5.0 members, as the Agency reports.
HOUSEHOLD_SIZES = (1, 2, 3, 4, 5, 6, 7, 8)
HOUSEHOLD_SHARES = (3.2, 6.9, 10.7, 16.7, 23.4, 12.7, 12.7, 12.6)


@dataclass
class GeneratorConfig:
    """The dataset of record: fraud at the rate real card traffic runs at,
    legitimate transfers that share fraud's shapes, fraud that shares legitimate
    ones, and labels as incomplete as real ones."""
    n_persons: int = 50_000
    n_transactions: int = 500_000
    fraud_rate: float = 0.002
    days: int = 30
    seed: int = 42
    # Class overlap, so the benchmark is not trivially separable.
    new_account_share: float = 0.12    # legit accounts opened recently
    hard_negative_share: float = 0.08  # legit transfers that look suspicious
    start_date: str = "2025-01-01"

    active_call_base_rate: float = 0.10      # ordinary transactions
    active_call_app_rate: float = 0.45       # an APP victim is on the phone
    app_time_stretch: tuple = (1.0, 3.5)     # victim listening to instructions: slower
    decision_time_sigma: float = 0.75        # lognormal spread within one client
    app_moderate_share: float = 0.60
    aged_fraud_share: float = 0.50
    ato_stealth_share: float = 0.60
    mule_recruited_share: float = 0.50       # recruited people, not made accounts
    mule_senders: tuple = (3, 11)            # integers(lo, hi)
    mule_gap_minutes: tuple = (5, 60)
    structuring_events: tuple = (3, 9)
    structuring_gap_minutes: tuple = (10, 90)
    structuring_fraction: tuple = (0.70, 0.99)
    phone_change_share: float = 0.04
    collector_share: float = 0.01
    split_payment_share: float = 0.003
    round_amount_share: float = 0.90
    unreported_fraud_share: float = 0.10


#: The profile being generated, set by generator.build_dataset; make_event reads it.
PROFILE = GeneratorConfig()


# --- Issuing banks ------------------------------------------------------------
# bin,code,name,cards_mln, one row per BIN; nothing stands in for it.
BANKS_SOURCE = "banks.csv"


def _load_banks():
    """The banks' BINs from BANKS_SOURCE; raises if it is missing or empty."""
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), BANKS_SOURCE)
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"{path} not found: supply the UzCard/HUMO BIN registry as CSV with the "
            f"header bin,code,name,cards_mln.")
    with open(path, newline="", encoding="utf-8") as fh:
        rows = [{"bin": r["bin"].strip(), "code": r["code"].strip(),
                 "name": r["name"].strip(),
                 "cards_mln": float(r.get("cards_mln") or 0.0)}
                for r in csv.DictReader(fh) if r.get("bin", "").strip()]
    if not rows:
        raise ValueError(f"{path} has no BIN row")
    return rows


BANKS = _load_banks()


def _bank_weights():
    """Per-BIN weights: each bank's cards in circulation, split across its BINs, so
    the generated cards follow the real bank concentration."""
    bins_per_bank = Counter(b["name"] for b in BANKS)
    raw = [b["cards_mln"] / bins_per_bank[b["name"]] for b in BANKS]
    total = sum(raw)
    if total <= 0:
        raise ValueError(f"{BANKS_SOURCE} has no cards_mln figures")
    return [w / total for w in raw]


BANK_WEIGHTS = _bank_weights()

# --- Name components (synthetic) - split is for grammar only, no gender stored
MALE_FIRST = ["Sardor", "Jasur", "Bekzod", "Aziz", "Otabek", "Sherzod", "Akmal",
              "Bobur", "Doniyor", "Ulugbek", "Farrux", "Javohir", "Sanjar",
              "Rustam", "Timur"]
FEMALE_FIRST = ["Nilufar", "Zilola", "Malika", "Dilnoza", "Sevara", "Gulnora",
                "Shahnoza", "Kamola", "Feruza", "Madina", "Charos", "Nigora",
                "Zarina", "Laylo", "Oysha"]
SURNAME_STEMS = ["Karim", "Rahim", "Yusup", "Tursun", "Umar", "Nazar", "Sulton",
                 "Xolmat", "Qodir", "Mirza", "Yormat", "Saidjon", "Ibragim",
                 "Bekmurod", "Toshpulat"]
