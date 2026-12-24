#######################################################################
# Script Name   : generate_sample_claims.py
# Objective     : Create the mock wholesaler claims file (250,000 rows) used to
#                 test the chunked processor. Contains deliberate problems:
#                 messy territory text, invalid territories, zero or negative
#                 quantities, blank rebates and out-of-range rebates.
# Created By    : Nikhilesh
# Created Date  : 24-12-26
# Modified Date : NIL
# Modified By   : NIL
#
# Comments (inputs we need to pass):
#   1. config/settings.ini - [paths] input_csv (where the generated file is written)
#   No command-line arguments are needed. Run with:
#   python src/generate_sample_claims.py
#######################################################################

# Pseudocode:
#
#   Step 1 : Read the output path from settings.ini and start logging.
#   Step 2 : Fix the random seed (42) so the file is identical every time.
#   Step 3 : Build 250,000 claim rows, with about 1% bad values per rule.
#   Step 4 : Write the rows to the CSV one at a time with csv.writer.
#   Step 5 : Log the row count. Exit 0 on success, 1 on failure.


# =====================================================================
# IMPORTS
# =====================================================================
import configparser  # reads the settings.ini file
import csv  # writes the CSV file row by row
import logging  # writes log messages instead of print()
import random  # random values (seeded, so the result is repeatable)
import sys  # gives access to stdout and to sys.exit()
from datetime import date, timedelta  # builds random 2026 dates
from pathlib import Path  # builds file paths that work on any operating system


# =====================================================================
# PROJECT PATHS AND CONSTANTS
# =====================================================================
# The project folder: this file is in src/, so one level up is the project root
PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Location of the settings file, built from the project root
CONFIG_FILE = PROJECT_ROOT / "config" / "settings.ini"
# Number of claims to generate
TOTAL_CLAIMS = 250_000
# Column names written on the first line of the file
HEADER = ["claim_id", "drug_code", "territory", "vials_qty", "unit_price_usd", "rebate_pct", "claim_date"]
# The five products and the price band of each one (min, max) in USD
PRICE_BANDS = {
    "DRG-ONC-01": (450.00, 1200.00),  # oncology
    "DRG-IMM-02": (300.00, 800.00),  # immunology
    "DRG-CRD-03": (45.00, 120.00),  # cardiology
    "DRG-NEU-04": (200.00, 600.00),  # neurology
    "DRG-ONC-05": (450.00, 1200.00),  # oncology
}
# The four valid territories
TERRITORIES = ["NORTH", "SOUTH", "EAST", "WEST"]
# Values used for the roughly 1% invalid territories
INVALID_TERRITORIES = ["UNKNOWN_ZONE", "CENTRAL"]
# Share of rows that get each deliberate problem
BAD_TERRITORY_RATE = 0.01
BAD_QTY_RATE = 0.01
BLANK_REBATE_RATE = 0.05
BAD_REBATE_RATE = 0.01
# First day of the year 2026, the base for random dates
YEAR_START = date(2026, 1, 1)


# =====================================================================
# STEP 1 : Configuration & Logging - reads the output path from settings.ini
# =====================================================================
def load_output_path() -> Path:
    """Return the path of the CSV file to create."""
    config = configparser.ConfigParser()  # empty settings holder
    if not config.read(CONFIG_FILE, encoding="utf-8"):  # empty list = file missing
        raise FileNotFoundError(f"Config file not found: {CONFIG_FILE}")
    # fallback gives the standard path if the key is missing
    return PROJECT_ROOT / config.get("paths", "input_csv", fallback="data/incoming/wholesaler_claims_250k.csv")


# =====================================================================
# STEP 1 : Configuration & Logging - sends log messages to the console
# =====================================================================
def setup_logging() -> None:
    """Configure logging to stdout."""
    logging.basicConfig(
        level=logging.INFO,  # show INFO, WARNING and ERROR messages
        format="%(asctime)s | %(levelname)s | %(message)s",  # same layout as the processor
        handlers=[logging.StreamHandler(sys.stdout)],  # the console only
    )


# =====================================================================
# STEP 3 : Row Generation - picks the territory text. Most are valid but
#          written with mixed case or spaces; about 1% are invalid zones.
# =====================================================================
def make_territory() -> str:
    """Return a territory value such as ' north ', 'EAST' or 'UNKNOWN_ZONE'."""
    if random.random() < BAD_TERRITORY_RATE:  # about 1%: invalid zone
        return random.choice(INVALID_TERRITORIES)
    base = random.choice(TERRITORIES)  # a valid territory name
    # the same name written in several messy ways
    return random.choice([base, base.lower(), base.title(), f" {base.lower()} ", f" {base} "])


# =====================================================================
# STEP 3 : Row Generation - picks the quantity. Valid is 1 to 20;
#          about 1% are 0 or negative.
# =====================================================================
def make_quantity() -> int:
    """Return a vial quantity."""
    if random.random() < BAD_QTY_RATE:  # about 1%: invalid quantity
        return random.choice([0, -1, -2, -5])
    return random.randint(1, 20)


# =====================================================================
# STEP 3 : Row Generation - picks the rebate percentage as text. About 5% are
#          blank, about 1% are above 25, the rest are 0.0 to 20.0.
# =====================================================================
def make_rebate() -> str:
    """Return the rebate as text ('' for a blank cell)."""
    draw = random.random()  # one random number decides which kind of rebate
    if draw < BLANK_REBATE_RATE:  # about 5%: blank
        return ""
    if draw < BLANK_REBATE_RATE + BAD_REBATE_RATE:  # about 1%: out of range
        return f"{random.uniform(25.5, 40.0):.2f}"
    return f"{random.uniform(0.0, 20.0):.2f}"  # normal rebate


# =====================================================================
# STEP 3 : Row Generation - builds one complete claim row
# =====================================================================
def make_claim(number: int) -> list:
    """Return the values of claim number `number` (1-based)."""
    drug_code = random.choice(list(PRICE_BANDS))  # uniform across the 5 products
    low, high = PRICE_BANDS[drug_code]  # the price band of that product
    return [
        f"CLM-{number:06d}",  # CLM-000001 ... CLM-250000
        drug_code,
        make_territory(),
        make_quantity(),
        f"{random.uniform(low, high):.2f}",  # price within the band
        make_rebate(),
        (YEAR_START + timedelta(days=random.randrange(365))).isoformat(),  # a day in 2026
    ]


# =====================================================================
# STEP 4 : File Writing - writes the header and all rows with csv.writer
# =====================================================================
def write_claims(output_path: Path, total: int) -> None:
    """Write `total` claims to the CSV file."""
    output_path.parent.mkdir(parents=True, exist_ok=True)  # create data/incoming/ if missing
    # newline="" is required by the csv module so no blank lines appear on Windows
    with output_path.open("w", newline="", encoding="utf-8") as csv_file:
        writer = csv.writer(csv_file)  # converts lists to CSV lines
        writer.writerow(HEADER)  # first line: column names
        for number in range(1, total + 1):  # one row at a time: memory stays small
            writer.writerow(make_claim(number))


# =====================================================================
# MAIN : Runs the steps and returns the exit code (0 = success, 1 = failure)
# =====================================================================
def main() -> int:
    setup_logging()  # STEP 1
    logging.info("generate_sample_claims.py started")
    try:
        output_path = load_output_path()  # STEP 1: where to write
        random.seed(42)  # STEP 2: fixed seed, so every run creates the same file
        write_claims(output_path, TOTAL_CLAIMS)  # STEPS 3 and 4
    except Exception:
        logging.exception("Sample data generation failed - see the error above")
        return 1  # non-zero exit code tells the caller that the run failed
    logging.info("STEP 5: Generated %d claims -> %s", TOTAL_CLAIMS, output_path)  # STEP 5
    return 0  # exit code 0 = success


# =====================================================================
# SCRIPT START : Runs main() only when this file is run directly and
#                passes its return value to the operating system
# =====================================================================
if __name__ == "__main__":
    sys.exit(main())
