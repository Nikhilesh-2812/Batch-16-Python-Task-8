#######################################################################
# Script Name   : chunked_claims_processor.py
# Objective     : Process the 250,000-row wholesaler claims file in memory-safe
#                 batches of 10,000 rows using a generator. Clean and validate
#                 each batch, append rejected rows to a quarantine CSV, keep a
#                 running total per territory and drug code, then reload
#                 stg_claims_territory_summary in one transaction. Measure
#                 run time and peak memory and prove the row counts balance.
# Created By    : Nikhilesh
# Created Date  : 24-12-26
# Modified Date : NIL
# Modified By   : NIL
#
# Comments (inputs we need to pass):
#   1. config/settings.ini
#        [database]   - host, port, dbname, user, password
#        [paths]      - input_csv, quarantine_csv, sql_init_file, log_file
#        [processing] - chunk_size, max_rebate_pct, valid_territories
#   2. sql/create_claims_summary_table.sql - creates the summary table
#   3. data/incoming/wholesaler_claims_250k.csv - created by src/generate_sample_claims.py
#   No command-line arguments are needed. Run with:
#   python src/chunked_claims_processor.py
#######################################################################

# Pseudocode:
#
#   Step 1 : Read settings.ini, create the folders, start logging, the timer and the memory tracker.
#   Step 2 : Connect to PostgreSQL and create the summary table.
#   Step 3 : Stream the CSV in batches of 10,000 rows with a generator.
#   Step 4 : Clean each batch and append the rejected rows to the quarantine CSV.
#   Step 5 : Fold each batch's totals into one running summary (raw batches are not kept).
#   Step 6 : Check that source rows = valid rows + quarantined rows.
#   Step 7 : Reload the summary table in one transaction.
#   Step 8 : Log the run time and peak memory. Exit 0 on success, 1 on failure.


# =====================================================================
# IMPORTS
# =====================================================================
import configparser  # reads the settings.ini file
import logging  # writes log messages instead of print()
import sys  # gives access to stdout and to sys.exit()
import time  # perf_counter measures how long the run takes
import tracemalloc  # measures peak memory used by Python
from datetime import datetime  # log file name and start message
from math import ceil  # rounds the chunk count up
from pathlib import Path  # builds file paths that work on any operating system
from typing import Iterator  # type hint for the generator

import pandas as pd  # reads the CSV in chunks and cleans each chunk
from sqlalchemy import Engine, create_engine, text  # database connection and SQL


# =====================================================================
# PROJECT PATHS AND CONSTANTS
# =====================================================================
# The project folder: this file is in src/, so one level up is the project root
PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Location of the settings file, built from the project root
CONFIG_FILE = PROJECT_ROOT / "config" / "settings.ini"
# Name of the destination table
TABLE_NAME = "stg_claims_territory_summary"
# SQL that empties the destination table before a new load
TRUNCATE_SQL = text(f"TRUNCATE TABLE {TABLE_NAME}")
# Columns every claims file must contain
REQUIRED_COLUMNS = ["claim_id", "drug_code", "territory", "vials_qty", "unit_price_usd", "rebate_pct", "claim_date"]
# Columns of the quarantine CSV: the original columns plus the reason
QUARANTINE_COLUMNS = REQUIRED_COLUMNS + ["rejection_reason"]
# Columns of the summary table (without loaded_at, which PostgreSQL fills in)
SUMMARY_COLUMNS = ["territory", "drug_code", "claim_count", "total_vials", "gross_sales_usd", "net_sales_usd"]
# Bytes in one megabyte, used to convert the memory figure
BYTES_PER_MB = 1024 * 1024


# =====================================================================
# PART A - STEP 1 : Configuration - reads settings.ini and returns the
#                   processing settings. Missing keys use safe defaults.
# =====================================================================
def load_config() -> configparser.ConfigParser:
    """Read settings.ini and fail clearly if it is missing."""
    config = configparser.ConfigParser()  # empty settings holder
    # read() returns the list of files it managed to read; empty list = file missing
    if not config.read(CONFIG_FILE, encoding="utf-8"):
        raise FileNotFoundError(f"Config file not found: {CONFIG_FILE}")
    return config


# =====================================================================
# PART A - STEP 1 : Configuration - turns the settings into ready-to-use
#                   values (paths, numbers, the set of valid territories).
#                   config.get(..., fallback=...) is the safe default for a
#                   missing key. The database login has no default.
# =====================================================================
def read_settings(config: configparser.ConfigParser) -> dict:
    """Return all processing settings in one dictionary."""
    chunk_size = config.getint("processing", "chunk_size", fallback=10000)  # rows per batch
    if chunk_size <= 0:  # a batch size of zero or less makes no sense
        raise ValueError(f"chunk_size must be greater than 0 (got {chunk_size})")
    territories = config.get("processing", "valid_territories", fallback="NORTH,SOUTH,EAST,WEST")
    return {
        "chunk_size": chunk_size,
        "max_rebate_pct": config.getfloat("processing", "max_rebate_pct", fallback=25.0),
        # uppercase set: fast membership test later
        "valid_territories": {name.strip().upper() for name in territories.split(",") if name.strip()},
        "input_csv": PROJECT_ROOT / config.get("paths", "input_csv", fallback="data/incoming/wholesaler_claims_250k.csv"),
        "quarantine_csv": PROJECT_ROOT / config.get("paths", "quarantine_csv", fallback="output/quarantined_claims.csv"),
        "sql_init_file": PROJECT_ROOT / config.get("paths", "sql_init_file", fallback="sql/create_claims_summary_table.sql"),
        "log_file": PROJECT_ROOT / config.get("paths", "log_file", fallback="logs/chunked_processor.log"),
    }


# =====================================================================
# PART A - STEP 1 : Configuration - makes sure output/, logs/ and
#                   data/incoming/ exist
# =====================================================================
def create_directories(settings: dict) -> None:
    """Create the folders used at runtime."""
    folders = [settings["quarantine_csv"].parent, settings["log_file"].parent, settings["input_csv"].parent]
    for folder in folders:  # parents=True builds missing levels, exist_ok=True ignores existing ones
        folder.mkdir(parents=True, exist_ok=True)


# =====================================================================
# PART A - STEP 1 : Logging - builds the log file path: the folder from
#                   settings.ini + script name + today's date
# =====================================================================
def build_log_path(settings: dict) -> Path:
    """Return e.g. logs/chunked_claims_processor_20261224.log."""
    return settings["log_file"].parent / f"{Path(__file__).stem}_{datetime.now().strftime('%Y%m%d')}.log"


# =====================================================================
# PART A - STEP 1 : Logging - sends every log message to both the console
#                   and the log file
# =====================================================================
def setup_logging(log_file: Path) -> None:
    """Configure logging to stdout and to the log file."""
    logging.basicConfig(
        level=logging.INFO,  # show INFO, WARNING and ERROR messages
        format="%(asctime)s | %(levelname)s | %(message)s",  # required log layout (pipes)
        handlers=[
            logging.StreamHandler(sys.stdout),  # destination 1: the console
            logging.FileHandler(log_file, encoding="utf-8"),  # destination 2: the log file
        ],
    )


# =====================================================================
# PART A - STEP 2 : Database Initialization - builds the connection URL,
#                   creates the SQLAlchemy engine and tests the connection
# =====================================================================
def create_db_engine(config: configparser.ConfigParser) -> Engine:
    """Build the engine and check that the database is reachable."""
    db = config["database"]  # the [database] section
    host = db.get("host", "localhost")  # safe defaults for the non-secret parts
    port = db.get("port", "5432")
    # Connection address: postgresql+driver://user:password@host:port/database
    url = f"postgresql+psycopg2://{db['user']}:{db['password']}@{host}:{port}/{db['dbname']}"
    engine = create_engine(url)  # prepares the connection manager (no login yet)
    with engine.connect():  # real login: a wrong password or stopped server fails here
        logging.info("Connected to database: %s", db["dbname"])
    return engine


# =====================================================================
# PART A - STEP 2 : Database Initialization - runs create_claims_summary_table.sql
#                   inside a transaction so the table exists before loading
# =====================================================================
def init_schema(engine: Engine, sql_file_path: Path) -> None:
    """Create the summary table if it does not exist."""
    if not sql_file_path.exists():  # fail clearly if the SQL file is missing
        raise FileNotFoundError(f"SQL file not found: {sql_file_path}")
    sql_script = sql_file_path.read_text(encoding="utf-8")  # file -> one text string
    with engine.begin() as conn:  # transaction: all statements saved, or none
        conn.exec_driver_sql(sql_script)  # send the raw SQL to PostgreSQL
    logging.info("Successfully executed SQL script: %s", sql_file_path.name)


# =====================================================================
# PART B - STEP 3 : Chunked Reader - checks the input file exists and has
#                   every required column, reading only the header line
# =====================================================================
def check_input_file(csv_path: Path) -> None:
    """Raise a clear error if the file is missing or lacks required columns."""
    if not csv_path.exists():  # fail clearly if the claims file is missing
        raise FileNotFoundError(f"Input file not found: {csv_path} (run src/generate_sample_claims.py first)")
    header = pd.read_csv(csv_path, nrows=0, dtype=str)  # nrows=0: header only, no data rows
    missing = [name for name in REQUIRED_COLUMNS if name not in [col.strip() for col in header.columns]]
    if missing:
        raise ValueError(f"Input file is missing required column(s): {', '.join(missing)}")


# =====================================================================
# PART B - STEP 3 : Chunked Reader - counts the batches that will be read, so
#                   the log can show "Chunk 3/25". Counts lines in binary
#                   mode (one line at a time), so memory stays small.
# =====================================================================
def count_chunks(csv_path: Path, chunk_size: int) -> int:
    """Return how many batches the file will produce."""
    with csv_path.open("rb") as csv_file:  # binary mode is the fastest way to count lines
        data_rows = sum(1 for _ in csv_file) - 1  # minus the header line
    return max(ceil(data_rows / chunk_size), 1)


# =====================================================================
# PART B - STEP 3 : Chunked Reader - removes the quarantine file left by an
#                   earlier run, so old rows never mix with new ones
# =====================================================================
def reset_quarantine_file(quarantine_csv: Path) -> None:
    """Delete the old quarantine file if it exists."""
    quarantine_csv.unlink(missing_ok=True)  # missing_ok: no error if there is nothing to delete


# =====================================================================
# PART B - STEP 3 : Chunked Reader - THE GENERATOR. It reads the file in
#                   batches and hands over one batch at a time with yield,
#                   so only one batch is in memory at any moment.
# =====================================================================
def stream_claims_chunks(csv_path: Path, chunk_size: int) -> Iterator[tuple[int, pd.DataFrame]]:
    """Yield (chunk_index, chunk_df) with chunk_index starting at 1."""
    # dtype=str: every value is read as text; cleaning decides what it means.
    # keep_default_na=False: only an empty cell is missing (text such as "NA" stays text).
    reader = pd.read_csv(
        csv_path, chunksize=chunk_size, dtype=str, keep_default_na=False, na_values=[""], encoding="utf-8-sig"
    )
    with reader:  # closes the file when the generator finishes or is stopped
        for chunk_index, chunk_df in enumerate(reader, start=1):  # one batch per loop
            chunk_df.columns = [name.strip() for name in chunk_df.columns]  # tolerate spaces in headers
            yield chunk_index, chunk_df  # pause here and hand the batch to the caller


# =====================================================================
# PART C - STEP 4 : Cleansing & Validation - cleans one batch and splits it
#                   into valid rows (typed, with gross and net sales) and
#                   quarantined rows (with ONE rejection_reason each).
#                   Priority when several rules fail:
#                   INVALID_QTY, then REBATE_OUT_OF_RANGE, then
#                   INVALID_TERRITORY, then INVALID_DATA.
# =====================================================================
def process_chunk(raw: pd.DataFrame, valid_territories: set[str], max_rebate_pct: float) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (valid_rows, quarantined_rows) for one batch."""
    # Field normalization: trim and uppercase territory and drug_code
    territory = raw["territory"].astype("string").str.strip().str.upper()
    drug_code = raw["drug_code"].astype("string").str.strip().str.upper()

    # Numbers: unreadable values become NaN so they can be flagged below
    qty = pd.to_numeric(raw["vials_qty"].str.strip(), errors="coerce")
    price = pd.to_numeric(raw["unit_price_usd"].str.strip(), errors="coerce")
    rebate_text = raw["rebate_pct"].str.strip()
    rebate_blank = rebate_text.isna() | rebate_text.eq("")  # a truly empty rebate cell
    rebate = pd.to_numeric(rebate_text, errors="coerce")  # blank -> NaN

    # The rules (each is True for a failing row)
    bad_qty = qty.isna() | (qty % 1 != 0) | (qty <= 0)  # missing, not whole, or zero/negative
    bad_rebate = (rebate.isna() & ~rebate_blank) | (rebate < 0) | (rebate > max_rebate_pct)  # blank is fine (becomes 0)
    bad_territory = ~territory.isin(list(valid_territories))  # not one of the valid territories
    bad_data = raw["claim_id"].isna() | drug_code.isna() | price.isna() | (price < 0)  # other unusable values

    # Exactly one reason per row: later lines override earlier ones, so the
    # highest priority rule (INVALID_QTY) is applied last
    reason = pd.Series("", index=raw.index, dtype=object)
    reason = reason.mask(bad_data, "INVALID_DATA")
    reason = reason.mask(bad_territory, "INVALID_TERRITORY")
    reason = reason.mask(bad_rebate, "REBATE_OUT_OF_RANGE")
    reason = reason.mask(bad_qty, "INVALID_QTY")
    failed = reason != ""  # True for every rejected row

    # Quarantined rows keep their original text (nothing is lost); territory and
    # drug_code are shown normalized, and a blank rebate is shown as 0.00
    quarantined = raw.loc[failed, REQUIRED_COLUMNS].copy()
    quarantined["territory"] = territory[failed]
    quarantined["drug_code"] = drug_code[failed]
    quarantined["rebate_pct"] = rebate_text.where(~rebate_blank, "0.00")[failed]
    quarantined["rejection_reason"] = reason[failed]

    # Valid rows get their final types and the commercial calculations
    valid = pd.DataFrame({
        "claim_id": raw.loc[~failed, "claim_id"],
        "territory": territory[~failed].astype(object),
        "drug_code": drug_code[~failed].astype(object),
        "vials_qty": qty[~failed].astype("int64"),  # whole numbers
        "unit_price_usd": price[~failed].astype("float64"),
        "rebate_pct": rebate[~failed].fillna(0.0).astype("float64"),  # blank rebate -> 0.00
    })
    valid["gross_sales_usd"] = valid["vials_qty"] * valid["unit_price_usd"]
    valid["net_sales_usd"] = valid["gross_sales_usd"] * (1 - valid["rebate_pct"] / 100.0)
    return valid, quarantined


# =====================================================================
# PART C - STEP 4 : Append-Mode Quarantine - appends rejected rows to the
#                   quarantine CSV. The header is written only the first
#                   time. Returns True once the header has been written.
# =====================================================================
def append_quarantine(quarantined: pd.DataFrame, csv_path: Path, header_written: bool) -> bool:
    """Append rows with to_csv(mode='a') and return the updated header state."""
    if quarantined.empty:  # nothing rejected in this batch
        return header_written
    quarantined.reindex(columns=QUARANTINE_COLUMNS).to_csv(
        csv_path, mode="a", index=False, header=not header_written  # header only on the first write
    )
    return True


# =====================================================================
# PART D - STEP 5 : Running Aggregation - totals one batch per territory
#                   and drug code
# =====================================================================
def aggregate_chunk(valid: pd.DataFrame) -> pd.DataFrame:
    """Return one row per (territory, drug_code) for this batch."""
    return valid.groupby(["territory", "drug_code"]).agg(
        claim_count=("claim_id", "count"),
        total_vials=("vials_qty", "sum"),
        gross_sales_usd=("gross_sales_usd", "sum"),
        net_sales_usd=("net_sales_usd", "sum"),
    )


# =====================================================================
# PART D - STEP 5 : Running Aggregation - folds a batch's totals into the
#                   running totals dictionary. At most 20 entries are ever
#                   stored, no matter how large the file is.
# =====================================================================
def fold_into_totals(totals: dict, chunk_totals: pd.DataFrame) -> None:
    """Add this batch's totals to the running totals."""
    for (territory, drug_code), row in chunk_totals.iterrows():  # one row per group (20 at most)
        # setdefault creates [0, 0, 0.0, 0.0] the first time a key is seen
        running = totals.setdefault((territory, drug_code), [0, 0, 0.0, 0.0])
        running[0] += int(row["claim_count"])
        running[1] += int(row["total_vials"])
        running[2] += float(row["gross_sales_usd"])
        running[3] += float(row["net_sales_usd"])


# =====================================================================
# PART D - STEP 5 : Running Aggregation - turns the running totals into the
#                   final table: money rounded to 2 decimals, sorted
# =====================================================================
def build_summary(totals: dict) -> pd.DataFrame:
    """Return the final summary DataFrame."""
    rows = [
        {"territory": key[0], "drug_code": key[1], "claim_count": v[0], "total_vials": v[1],
         "gross_sales_usd": round(v[2], 2), "net_sales_usd": round(v[3], 2)}
        for key, v in sorted(totals.items())  # sorted by territory, then drug code
    ]
    return pd.DataFrame(rows, columns=SUMMARY_COLUMNS)


# =====================================================================
# PART E - STEP 6 : Reconciliation Audit - proves that no row was lost:
#                   source = valid + quarantined, and sum(claim_count) = valid
# =====================================================================
def reconcile(source_rows: int, valid_rows: int, quarantined_rows: int, summary: pd.DataFrame) -> bool:
    """Log the audit result and return True when both checks pass."""
    summed_claims = int(summary["claim_count"].sum()) if not summary.empty else 0
    rows_balanced = source_rows == valid_rows + quarantined_rows  # check 1
    claims_balanced = summed_claims == valid_rows  # check 2
    if rows_balanced and claims_balanced:
        logging.info("Status: BALANCED | Total: %d | Valid: %d | Quarantined: %d", source_rows, valid_rows, quarantined_rows)
        logging.info("Check: sum(claim_count)=%d equals valid rows=%d", summed_claims, valid_rows)
        return True
    logging.error("Status: UNBALANCED | Total: %d | Valid: %d | Quarantined: %d | sum(claim_count): %d",
                  source_rows, valid_rows, quarantined_rows, summed_claims)
    return False


# =====================================================================
# PART D - STEP 7 : Atomic Database Load - empties the summary table and
#                   inserts the final rows in ONE transaction, so a re-run
#                   gives the same result and a failure keeps the old data
# =====================================================================
def load_summary(engine: Engine, summary: pd.DataFrame) -> int:
    """Truncate the table, append the rows and return how many were written."""
    with engine.begin() as conn:  # transaction: commit on success, rollback on error
        conn.execute(TRUNCATE_SQL)  # step 1: remove the previous load
        if not summary.empty:  # nothing to insert if no valid claims
            summary.to_sql(name=TABLE_NAME, con=conn, if_exists="append", index=False)  # step 2: insert
    return len(summary)


# =====================================================================
# PIPELINE : Runs the steps in order. Returns True on success, False if
#            the run had to stop (for example the audit did not balance).
# =====================================================================
def run_pipeline(engine: Engine, settings: dict) -> bool:
    """Run the full chunked claims process."""
    # PART A - STEP 2 : Database Initialization
    logging.info("step_2: Creating the summary table started")
    init_schema(engine, settings["sql_init_file"])
    logging.info("step_2: Summary table ready - completed successfully.")

    # PART B - STEP 3 : Chunked Reader
    logging.info("step_3: Streaming claims in batches of %d started", settings["chunk_size"])
    check_input_file(settings["input_csv"])
    total_chunks = count_chunks(settings["input_csv"], settings["chunk_size"])
    reset_quarantine_file(settings["quarantine_csv"])  # no rows from an earlier run

    totals: dict = {}  # PART D: the running totals (never more than 20 entries)
    source_rows = valid_rows = quarantined_rows = 0  # the control totals
    header_written = False  # becomes True after the first quarantine write

    for chunk_index, raw in stream_claims_chunks(settings["input_csv"], settings["chunk_size"]):
        # PART C - STEP 4 : cleanse, validate, quarantine
        valid, quarantined = process_chunk(raw, settings["valid_territories"], settings["max_rebate_pct"])
        header_written = append_quarantine(quarantined, settings["quarantine_csv"], header_written)

        # PART D - STEP 5 : fold this batch into the running totals; the batch itself is then discarded
        if not valid.empty:
            fold_into_totals(totals, aggregate_chunk(valid))

        source_rows += len(raw)
        valid_rows += len(valid)
        quarantined_rows += len(quarantined)
        logging.info("Chunk %d/%d | rows=%d | valid=%d | quarantined=%d",
                     chunk_index, total_chunks, len(raw), len(valid), len(quarantined))
    logging.info("step_3: Streaming completed successfully - %d chunk(s) read.", total_chunks)

    if not header_written:  # nothing was rejected: still leave a quarantine file with its header
        pd.DataFrame(columns=QUARANTINE_COLUMNS).to_csv(settings["quarantine_csv"], index=False)

    summary = build_summary(totals)  # round money to 2 decimals

    # PART E - STEP 6 : Reconciliation Audit (checked BEFORE loading)
    if not reconcile(source_rows, valid_rows, quarantined_rows, summary):
        logging.error("Reconciliation failed - nothing was loaded and the table was left unchanged")
        return False

    # PART D - STEP 7 : Atomic Database Load
    logging.info("step_7: Loading %s started", TABLE_NAME)
    loaded = load_summary(engine, summary)
    logging.info("step_7: Loading %s completed successfully - %d summary row(s).", TABLE_NAME, loaded)
    logging.info("Quarantine file: %s (%d row(s))", settings["quarantine_csv"].name, quarantined_rows)
    return True


# =====================================================================
# MAIN : Sets up configuration, logging, the timer and the memory tracker,
#        runs the pipeline and returns the exit code (0 = success, 1 = failure)
# =====================================================================
def main() -> int:
    # PART A - STEP 1 : Configuration & Logging
    config = load_config()
    settings = read_settings(config)
    create_directories(settings)
    setup_logging(build_log_path(settings))
    logging.info("chunked_claims_processor.py started at %s", datetime.now().strftime("%d/%m/%Y %H:%M:%S"))
    logging.info("step_1: Configuration loaded and logging initialised - completed successfully.")

    tracemalloc.start()  # start measuring memory before the data is read
    started = time.perf_counter()  # start the stopwatch
    try:
        engine = create_db_engine(config)  # connect to PostgreSQL
        succeeded = run_pipeline(engine, settings)  # run every step
    except Exception:
        logging.exception("Pipeline failed - see the error above")  # logs the full error
        return 1  # non-zero exit code tells the caller that the run failed
    finally:  # runs on success and on failure
        elapsed = time.perf_counter() - started  # seconds since the stopwatch started
        peak_mb = tracemalloc.get_traced_memory()[1] / BYTES_PER_MB  # [1] is the peak, in bytes
        tracemalloc.stop()  # stop measuring
        logging.info("Execution Time: %.2f seconds", elapsed)
        logging.info("Peak Memory Usage: %.2f MB", peak_mb)

    if not succeeded:
        logging.error("Pipeline stopped - see the messages above")
        return 1
    logging.info("Pipeline finished successfully.")
    return 0  # exit code 0 = success


# =====================================================================
# SCRIPT START : Runs main() only when this file is run directly and
#                passes its return value to the operating system as the
#                exit status
# =====================================================================
if __name__ == "__main__":
    sys.exit(main())
