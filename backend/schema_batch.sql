-- Batch generation control/logging tables.

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'batch_run')
CREATE TABLE batch_run (
    batch_id              UNIQUEIDENTIFIER PRIMARY KEY,
    entity_type           VARCHAR(20) NOT NULL,     -- 'quote' | 'policy' | 'claim'
    lob_filter            VARCHAR(20) NOT NULL,      -- 'mixed' | 'liability' | 'life' | 'property'
    requested_count       INT NOT NULL,
    existing_pct          INT NOT NULL,              -- 25 | 50 | 75 | 100
    existing_target_count  INT NOT NULL,
    fresh_target_count     INT NOT NULL,
    submitted_count         INT NOT NULL DEFAULT 0,
    failed_count             INT NOT NULL DEFAULT 0,
    status                    VARCHAR(20) NOT NULL,   -- 'running' | 'submitted' | 'failed'
    notes                      NVARCHAR(1000) NULL,
    started_at                 DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    completed_at                DATETIME2 NULL
);

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'batch_item')
CREATE TABLE batch_item (
    id             BIGINT IDENTITY(1,1) PRIMARY KEY,
    batch_id       UNIQUEIDENTIFIER NOT NULL REFERENCES batch_run(batch_id),
    entity_id      UNIQUEIDENTIFIER NOT NULL,         -- quote_id (for quote/policy batches) or claim_id (for claim batches)
    lob            VARCHAR(20) NOT NULL,
    used_existing   BIT NOT NULL,                     -- targeted an existing customer/policyholder/claimed-policy, vs fresh
    created_at       DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_batch_item_batch_id')
CREATE INDEX IX_batch_item_batch_id ON batch_item(batch_id);
