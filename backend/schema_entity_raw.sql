-- Raw landing layer for a single legal entity's database. Applied identically to
-- each of Kafkaplay_Entity_UK / _DE / _BE. Append-only, untransformed: every event
-- the entity's Kafka consumer reads is landed here exactly as received, before any
-- cleansing/modeling happens in a later layer.

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'raw_events')
CREATE TABLE raw_events (
    id               BIGINT IDENTITY(1,1) PRIMARY KEY,
    event_id         UNIQUEIDENTIFIER NOT NULL UNIQUE,     -- natural key; guards against re-landing on restart
    event_type       VARCHAR(50) NOT NULL,
    event_version    INT NOT NULL,
    entity_code      VARCHAR(10) NOT NULL,                  -- 'uk' | 'de' | 'be' (this database's own entity)
    lob              VARCHAR(20) NOT NULL,
    correlation_id   UNIQUEIDENTIFIER NOT NULL,
    topic            VARCHAR(100) NOT NULL,
    kafka_partition  INT NOT NULL,
    kafka_offset     BIGINT NOT NULL,
    schema_id        INT NULL,
    source_system    VARCHAR(50) NOT NULL,
    occurred_at      DATETIME2 NOT NULL,
    landed_at        DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    raw_payload      NVARCHAR(MAX) NOT NULL                 -- the full, untouched event envelope JSON
);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_raw_events_correlation')
CREATE INDEX IX_raw_events_correlation ON raw_events(correlation_id);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_raw_events_event_type')
CREATE INDEX IX_raw_events_event_type ON raw_events(event_type);
