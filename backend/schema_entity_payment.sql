-- Payment domain for the confirmed layer - identical shape across all 3 entities
-- (payment details aren't LOB-specific, unlike stg_quote/stg_policy).

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'stg_payment')
CREATE TABLE stg_payment (
    payment_id      UNIQUEIDENTIFIER PRIMARY KEY,
    claim_id        UNIQUEIDENTIFIER NOT NULL,
    policy_id       UNIQUEIDENTIFIER NOT NULL,
    entity_code     VARCHAR(10) NOT NULL,
    lob             VARCHAR(20) NOT NULL,
    amount          DECIMAL(14,2) NOT NULL,
    payment_method  VARCHAR(30) NOT NULL,
    status          VARCHAR(20) NOT NULL,
    date_key        INT NOT NULL,
    paid_at         DATETIME2 NOT NULL,
    last_event_id   UNIQUEIDENTIFIER NOT NULL,
    schema_version  INT NOT NULL,
    confirmed_at    DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_stg_payment_claim_id')
CREATE INDEX IX_stg_payment_claim_id ON stg_payment(claim_id);

IF COL_LENGTH('gold_daily_summary', 'claims_paid') IS NULL
    ALTER TABLE gold_daily_summary ADD claims_paid INT NOT NULL DEFAULT 0;

IF COL_LENGTH('gold_daily_summary', 'payments_total') IS NULL
    ALTER TABLE gold_daily_summary ADD payments_total DECIMAL(18,2) NOT NULL DEFAULT 0;
