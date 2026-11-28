-- Quarantine table - identical across all 3 entity databases. One row per
-- (event, rule-violation): a single event that fails two rules produces two rows,
-- so rule failure counts can be aggregated cleanly later.

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'dq_rejects')
CREATE TABLE dq_rejects (
    id                 BIGINT IDENTITY(1,1) PRIMARY KEY,
    event_id           UNIQUEIDENTIFIER NOT NULL,
    event_type         VARCHAR(50) NOT NULL,
    entity_code        VARCHAR(10) NOT NULL,
    lob                VARCHAR(20) NOT NULL,
    correlation_id     UNIQUEIDENTIFIER NOT NULL,
    rule_failed        VARCHAR(100) NOT NULL,
    rule_detail        NVARCHAR(1000) NOT NULL,
    raw_payload        NVARCHAR(MAX) NOT NULL,
    resolution_status  VARCHAR(20) NOT NULL DEFAULT 'open',
    rejected_at        DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    resolved_at        DATETIME2 NULL
);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_dq_rejects_event_id')
CREATE INDEX IX_dq_rejects_event_id ON dq_rejects(event_id);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_dq_rejects_status')
CREATE INDEX IX_dq_rejects_status ON dq_rejects(resolution_status);
