-- Payment fact table for the main (cross-entity) data mart, mirroring fact_claim.

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'fact_payment')
CREATE TABLE fact_payment (
    payment_id   UNIQUEIDENTIFIER PRIMARY KEY,
    claim_id     UNIQUEIDENTIFIER NOT NULL,
    date_key     INT NOT NULL REFERENCES dim_date(date_key),
    lob_key      INT NOT NULL REFERENCES dim_lob(lob_key),
    status       VARCHAR(20) NOT NULL,
    amount       DECIMAL(14,2) NOT NULL,
    paid_at      DATETIME2 NOT NULL,
    updated_at   DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_fact_payment_datekey_lob')
CREATE INDEX IX_fact_payment_datekey_lob ON fact_payment(date_key, lob_key);
