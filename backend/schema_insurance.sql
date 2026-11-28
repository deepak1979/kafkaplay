-- Insurance domain schema: spine tables + per-LOB detail tables + Kafka event audit log.
-- Runs against the Kafkaplay database (created by init_db.py).

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'party')
CREATE TABLE party (
    party_id        UNIQUEIDENTIFIER PRIMARY KEY DEFAULT NEWID(),
    party_type      VARCHAR(20) NOT NULL,          -- 'customer' | 'broker'
    full_name       VARCHAR(200) NOT NULL,
    email           VARCHAR(200) NULL,
    phone           VARCHAR(50) NULL,
    date_of_birth   DATE NULL,                      -- PII: masked in read APIs for non-owning roles
    created_at      DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'quote')
CREATE TABLE quote (
    quote_id        UNIQUEIDENTIFIER PRIMARY KEY,
    lob             VARCHAR(20) NOT NULL,            -- 'liability' | 'life' | 'property'
    customer_id     UNIQUEIDENTIFIER NOT NULL REFERENCES party(party_id),
    broker_id       UNIQUEIDENTIFIER NULL REFERENCES party(party_id),
    status          VARCHAR(20) NOT NULL,            -- 'requested' | 'priced' | 'declined' | 'bound'
    premium_amount  DECIMAL(14,2) NULL,
    currency        CHAR(3) NOT NULL DEFAULT 'USD',
    correlation_id  UNIQUEIDENTIFIER NOT NULL,
    requested_at    DATETIME2 NOT NULL,
    priced_at       DATETIME2 NULL,
    created_at      DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'quote_liability_detail')
CREATE TABLE quote_liability_detail (
    quote_id            UNIQUEIDENTIFIER PRIMARY KEY REFERENCES quote(quote_id),
    coverage_limit       DECIMAL(14,2) NOT NULL,
    occurrence_type       VARCHAR(20) NOT NULL,      -- 'occurrence' | 'claims-made'
    deductible            DECIMAL(14,2) NOT NULL,
    industry_class        VARCHAR(100) NOT NULL
);

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'quote_life_detail')
CREATE TABLE quote_life_detail (
    quote_id            UNIQUEIDENTIFIER PRIMARY KEY REFERENCES quote(quote_id),
    sum_assured          DECIMAL(14,2) NOT NULL,
    term_years            INT NOT NULL,
    smoker                BIT NOT NULL,
    beneficiary_name      VARCHAR(200) NOT NULL
);

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'quote_property_detail')
CREATE TABLE quote_property_detail (
    quote_id            UNIQUEIDENTIFIER PRIMARY KEY REFERENCES quote(quote_id),
    property_address      VARCHAR(300) NOT NULL,
    property_value        DECIMAL(14,2) NOT NULL,
    construction_type     VARCHAR(50) NOT NULL,
    flood_zone             BIT NOT NULL DEFAULT 0
);

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'policy')
CREATE TABLE policy (
    policy_id        UNIQUEIDENTIFIER PRIMARY KEY,
    policy_number    VARCHAR(30) NOT NULL UNIQUE,
    quote_id          UNIQUEIDENTIFIER NOT NULL REFERENCES quote(quote_id),
    lob               VARCHAR(20) NOT NULL,
    customer_id       UNIQUEIDENTIFIER NOT NULL REFERENCES party(party_id),
    broker_id         UNIQUEIDENTIFIER NULL REFERENCES party(party_id),
    status            VARCHAR(20) NOT NULL,          -- 'bound' | 'cancelled' | 'expired'
    premium_amount    DECIMAL(14,2) NOT NULL,
    currency          CHAR(3) NOT NULL DEFAULT 'USD',
    effective_date    DATE NOT NULL,
    expiry_date       DATE NOT NULL,
    correlation_id    UNIQUEIDENTIFIER NOT NULL,
    bound_at          DATETIME2 NOT NULL,
    created_at        DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'claim')
CREATE TABLE claim (
    claim_id          UNIQUEIDENTIFIER PRIMARY KEY,
    claim_number      VARCHAR(30) NOT NULL UNIQUE,
    policy_id          UNIQUEIDENTIFIER NOT NULL REFERENCES policy(policy_id),
    lob                VARCHAR(20) NOT NULL,
    status             VARCHAR(20) NOT NULL,          -- 'submitted' | 'approved' | 'rejected' | 'paid'
    claim_amount        DECIMAL(14,2) NULL,
    approved_amount      DECIMAL(14,2) NULL,
    description          VARCHAR(1000) NULL,
    incident_date         DATE NULL,
    correlation_id        UNIQUEIDENTIFIER NOT NULL,
    submitted_at          DATETIME2 NOT NULL,
    processed_at          DATETIME2 NULL,
    created_at            DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

-- Governance / lineage: every consumer writes one row per event it handles,
-- independent of whatever it also does to its own business tables above.
IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'kafka_event_log')
CREATE TABLE kafka_event_log (
    id               BIGINT IDENTITY(1,1) PRIMARY KEY,
    event_id          UNIQUEIDENTIFIER NOT NULL,
    event_type        VARCHAR(50) NOT NULL,
    event_version     INT NOT NULL,
    lob               VARCHAR(20) NOT NULL,
    correlation_id    UNIQUEIDENTIFIER NOT NULL,
    topic             VARCHAR(100) NOT NULL,
    kafka_partition    INT NOT NULL,
    kafka_offset       BIGINT NOT NULL,
    schema_id          INT NULL,                       -- Apicurio global schema id embedded in the message
    source_system       VARCHAR(50) NOT NULL,
    consumer_name        VARCHAR(50) NOT NULL,           -- which service consumed this (pricing-engine, policy-engine, ...)
    occurred_at           DATETIME2 NOT NULL,
    consumed_at            DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    payload                NVARCHAR(MAX) NOT NULL
);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_kafka_event_log_correlation')
CREATE INDEX IX_kafka_event_log_correlation ON kafka_event_log(correlation_id);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_quote_correlation')
CREATE INDEX IX_quote_correlation ON quote(correlation_id);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_policy_correlation')
CREATE INDEX IX_policy_correlation ON policy(correlation_id);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_claim_correlation')
CREATE INDEX IX_claim_correlation ON claim(correlation_id);
