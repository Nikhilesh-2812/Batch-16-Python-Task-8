# Chunked Claims Processor

Processes a 250,000-row wholesaler claims file in memory-safe batches.

- `src/generate_sample_claims.py` creates `data/incoming/wholesaler_claims_250k.csv` (seed 42, repeatable).
- `src/chunked_claims_processor.py` streams the file in batches of `chunk_size` (10,000) rows with a
  generator, cleans each batch, appends rejected rows to `output/quarantined_claims.csv`
  (`INVALID_QTY`, `REBATE_OUT_OF_RANGE`, `INVALID_TERRITORY`), keeps a running total per
  territory and drug code, and reloads `stg_claims_territory_summary` in one transaction.
- The log shows every chunk, the audit line `Status: BALANCED | Total | Valid | Quarantined`,
  the execution time and the peak memory.
- Exit code 0 on success, 1 on failure.

## Setup
1. Create the database and user (see `config/settings.example.ini`).
2. Copy `config/settings.example.ini` to `config/settings.ini` and fill in the real values.
3. `pip install -r requirements.txt`
4. `python src/generate_sample_claims.py` (the CSV is not stored in Git)
5. `python src/chunked_claims_processor.py`
