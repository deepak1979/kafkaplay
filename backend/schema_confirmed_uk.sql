-- Confirmed (staging) layer for UK Entity - liability only. A row only exists here
-- once every DQ rule has passed; failures go to dq_rejects instead.

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'stg_quote')
CREATE TABLE stg_quote (
    quote_id         UNIQUEIDENTIFIER PRIMARY KEY,
    entity_code      VARCHAR(10) NOT NULL,
    lob              VARCHAR(20) NOT NULL,
    status           VARCHAR(20) NOT NULL,          -- 'requested' | 'priced' | 'bound'
    customer_name    VARCHAR(200) NOT NULL,
    customer_email   VARCHAR(200) NULL,
    customer_phone   VARCHAR(50) NULL,
    broker_name      VARCHAR(200) NULL,
    broker_email     VARCHAR(200) NULL,
    coverage_limit   DECIMAL(14,2) NULL,
    occurrence_type  VARCHAR(20) NULL,
    deductible       DECIMAL(14,2) NULL,
    industry_class   VARCHAR(100) NULL,
    premium_amount   DECIMAL(14,2) NULL,
    requested_at     DATETIME2 NOT NULL,
    priced_at        DATETIME2 NULL,
    bound_at         DATETIME2 NULL,
    last_event_id    UNIQUEIDENTIFIER NOT NULL,
    schema_version   INT NOT NULL,
    confirmed_at     DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'stg_policy')
CREATE TABLE stg_policy (
    policy_id        UNIQUEIDENTIFIER PRIMARY KEY,
    quote_id         UNIQUEIDENTIFIER NOT NULL,
    entity_code      VARCHAR(10) NOT NULL,
    lob              VARCHAR(20) NOT NULL,
    policy_number    VARCHAR(30) NOT NULL UNIQUE,
    status           VARCHAR(20) NOT NULL,
    premium_amount   DECIMAL(14,2) NOT NULL,
    currency         CHAR(3) NOT NULL,
    effective_date   DATE NOT NULL,
    expiry_date      DATE NOT NULL,
    coverage_limit   DECIMAL(14,2) NULL,
    occurrence_type  VARCHAR(20) NULL,
    deductible       DECIMAL(14,2) NULL,
    industry_class   VARCHAR(100) NULL,
    bound_at         DATETIME2 NOT NULL,
    last_event_id    UNIQUEIDENTIFIER NOT NULL,
    schema_version   INT NOT NULL,
    confirmed_at     DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'stg_claim')
CREATE TABLE stg_claim (
    claim_id         UNIQUEIDENTIFIER PRIMARY KEY,
    policy_id        UNIQUEIDENTIFIER NOT NULL,
    entity_code      VARCHAR(10) NOT NULL,
    lob              VARCHAR(20) NOT NULL,
    status           VARCHAR(20) NOT NULL,
    claim_amount     DECIMAL(14,2) NOT NULL,
    approved_amount  DECIMAL(14,2) NULL,
    description      VARCHAR(1000) NULL,
    incident_date    DATE NULL,
    submitted_at     DATETIME2 NOT NULL,
    processed_at     DATETIME2 NULL,
    last_event_id    UNIQUEIDENTIFIER NOT NULL,
    schema_version   INT NOT NULL,
    confirmed_at     DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_stg_claim_policy_id')
CREATE INDEX IX_stg_claim_policy_id ON stg_claim(policy_id);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_stg_policy_quote_id')
CREATE INDEX IX_stg_policy_quote_id ON stg_policy(quote_id);
