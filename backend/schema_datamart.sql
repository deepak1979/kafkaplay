-- Dimensional data mart: a small star schema fed in real time by the governed Kafka
-- events (via datamart_loader), kept separate from the OLTP tables (quote/policy/claim)
-- so the operational pipeline and the analytics cockpit never contend with each other.

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'dim_lob')
CREATE TABLE dim_lob (
    lob_key    INT IDENTITY(1,1) PRIMARY KEY,
    lob_name   VARCHAR(20) NOT NULL UNIQUE
);

IF NOT EXISTS (SELECT 1 FROM dim_lob)
INSERT INTO dim_lob (lob_name) VALUES ('liability'), ('life'), ('property');

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'dim_date')
CREATE TABLE dim_date (
    date_key      INT PRIMARY KEY,         -- YYYYMMDD
    full_date     DATE NOT NULL UNIQUE,
    year          INT NOT NULL,
    quarter       INT NOT NULL,
    quarter_name  VARCHAR(2) NOT NULL,     -- 'Q1'..'Q4'
    month         INT NOT NULL,
    month_name    VARCHAR(10) NOT NULL,
    day           INT NOT NULL,
    day_name      VARCHAR(10) NOT NULL,
    is_weekend    BIT NOT NULL
);

IF NOT EXISTS (SELECT 1 FROM dim_date)
BEGIN
    DECLARE @start DATE = '2024-01-01';
    DECLARE @end   DATE = '2028-12-31';
    ;WITH seq AS (
        SELECT 0 AS n
        UNION ALL
        SELECT n + 1 FROM seq WHERE n + 1 <= DATEDIFF(DAY, @start, @end)
    )
    INSERT INTO dim_date (date_key, full_date, year, quarter, quarter_name, month, month_name, day, day_name, is_weekend)
    SELECT
        CONVERT(INT, FORMAT(d, 'yyyyMMdd')) AS date_key,
        d AS full_date,
        YEAR(d) AS year,
        DATEPART(QUARTER, d) AS quarter,
        'Q' + CONVERT(VARCHAR(1), DATEPART(QUARTER, d)) AS quarter_name,
        MONTH(d) AS month,
        DATENAME(MONTH, d) AS month_name,
        DAY(d) AS day,
        DATENAME(WEEKDAY, d) AS day_name,
        CASE WHEN DATENAME(WEEKDAY, d) IN ('Saturday', 'Sunday') THEN 1 ELSE 0 END AS is_weekend
    FROM seq
    CROSS APPLY (SELECT DATEADD(DAY, n, @start) AS d) x
    OPTION (MAXRECURSION 0);
END

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'fact_quote')
CREATE TABLE fact_quote (
    quote_id        UNIQUEIDENTIFIER PRIMARY KEY,
    date_key        INT NOT NULL REFERENCES dim_date(date_key),
    lob_key         INT NOT NULL REFERENCES dim_lob(lob_key),
    status          VARCHAR(20) NOT NULL,          -- 'requested' | 'priced' | 'bound'
    premium_amount  DECIMAL(14,2) NULL,
    requested_at    DATETIME2 NOT NULL,
    updated_at      DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'fact_policy')
CREATE TABLE fact_policy (
    policy_id       UNIQUEIDENTIFIER PRIMARY KEY,
    quote_id        UNIQUEIDENTIFIER NOT NULL,
    date_key        INT NOT NULL REFERENCES dim_date(date_key),   -- bound date
    lob_key         INT NOT NULL REFERENCES dim_lob(lob_key),
    status          VARCHAR(20) NOT NULL,          -- 'bound'
    premium_amount  DECIMAL(14,2) NOT NULL,         -- contributes to GWP
    bound_at        DATETIME2 NOT NULL,
    updated_at      DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'fact_claim')
CREATE TABLE fact_claim (
    claim_id         UNIQUEIDENTIFIER PRIMARY KEY,
    policy_id        UNIQUEIDENTIFIER NOT NULL,
    date_key         INT NOT NULL REFERENCES dim_date(date_key),  -- submitted date
    lob_key          INT NOT NULL REFERENCES dim_lob(lob_key),
    status           VARCHAR(20) NOT NULL,          -- 'submitted' | 'approved' | 'rejected'
    claim_amount     DECIMAL(14,2) NOT NULL,
    approved_amount  DECIMAL(14,2) NULL,
    submitted_at     DATETIME2 NOT NULL,
    processed_at     DATETIME2 NULL,
    updated_at       DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

-- Pre-aggregated rollup - the "reusable aggregated figures" the cockpit actually reads,
-- refreshed incrementally (scoped to just the affected date/lob/entity_type) by
-- datamart_loader every time a fact row changes, rather than recomputed per request.
IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'dm_agg_summary')
CREATE TABLE dm_agg_summary (
    date_key       INT NOT NULL REFERENCES dim_date(date_key),
    lob_key        INT NOT NULL REFERENCES dim_lob(lob_key),
    entity_type    VARCHAR(10) NOT NULL,            -- 'quote' | 'policy' | 'claim'
    status         VARCHAR(20) NOT NULL,
    record_count   INT NOT NULL,
    amount_sum     DECIMAL(18,2) NOT NULL,
    updated_at     DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
    PRIMARY KEY (date_key, lob_key, entity_type, status)
);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_fact_quote_datekey_lob')
CREATE INDEX IX_fact_quote_datekey_lob ON fact_quote(date_key, lob_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_fact_policy_datekey_lob')
CREATE INDEX IX_fact_policy_datekey_lob ON fact_policy(date_key, lob_key);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_fact_claim_datekey_lob')
CREATE INDEX IX_fact_claim_datekey_lob ON fact_claim(date_key, lob_key);
