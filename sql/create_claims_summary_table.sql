CREATE TABLE IF NOT EXISTS stg_claims_territory_summary (
    territory        VARCHAR(20) NOT NULL,
    drug_code        VARCHAR(20) NOT NULL,
    claim_count      INT NOT NULL,
    total_vials      INT NOT NULL,
    gross_sales_usd  NUMERIC(14, 2) NOT NULL,
    net_sales_usd    NUMERIC(14, 2) NOT NULL,
    loaded_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (territory, drug_code)
);
