-- Transform/gold layer for one entity database: a conformed date dimension plus a
-- daily business summary, built FROM the confirmed (stg_*) tables - never from raw
-- Kafka again, since the whole point of the confirmation gate is that nothing
-- downstream needs to re-validate. Identical across all 3 entities (unlike the
-- LOB-specific stg_* schemas): these metric names are LOB-agnostic by design.

IF COL_LENGTH('stg_quote', 'date_key') IS NULL
    ALTER TABLE stg_quote ADD date_key INT NULL;

IF EXISTS (SELECT 1 FROM stg_quote WHERE date_key IS NULL)
    UPDATE stg_quote SET date_key = CONVERT(INT, FORMAT(requested_at, 'yyyyMMdd')) WHERE date_key IS NULL;

IF COL_LENGTH('stg_policy', 'date_key') IS NULL
    ALTER TABLE stg_policy ADD date_key INT NULL;

IF EXISTS (SELECT 1 FROM stg_policy WHERE date_key IS NULL)
    UPDATE stg_policy SET date_key = CONVERT(INT, FORMAT(bound_at, 'yyyyMMdd')) WHERE date_key IS NULL;

IF COL_LENGTH('stg_claim', 'date_key') IS NULL
    ALTER TABLE stg_claim ADD date_key INT NULL;

IF EXISTS (SELECT 1 FROM stg_claim WHERE date_key IS NULL)
    UPDATE stg_claim SET date_key = CONVERT(INT, FORMAT(submitted_at, 'yyyyMMdd')) WHERE date_key IS NULL;


IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'dim_date')
CREATE TABLE dim_date (
    date_key      INT PRIMARY KEY,
    full_date     DATE NOT NULL UNIQUE,
    year          INT NOT NULL,
    quarter       INT NOT NULL,
    quarter_name  VARCHAR(2) NOT NULL,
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
        CONVERT(INT, FORMAT(d, 'yyyyMMdd')),
        d, YEAR(d), DATEPART(QUARTER, d), 'Q' + CONVERT(VARCHAR(1), DATEPART(QUARTER, d)),
        MONTH(d), DATENAME(MONTH, d), DAY(d), DATENAME(WEEKDAY, d),
        CASE WHEN DATENAME(WEEKDAY, d) IN ('Saturday', 'Sunday') THEN 1 ELSE 0 END
    FROM seq
    CROSS APPLY (SELECT DATEADD(DAY, n, @start) AS d) x
    OPTION (MAXRECURSION 0);
END

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'gold_daily_summary')
CREATE TABLE gold_daily_summary (
    date_key          INT NOT NULL REFERENCES dim_date(date_key) PRIMARY KEY,
    entity_code       VARCHAR(10) NOT NULL,
    lob               VARCHAR(20) NOT NULL,
    quotes_requested  INT NOT NULL DEFAULT 0,
    quotes_bound      INT NOT NULL DEFAULT 0,
    policies_bound    INT NOT NULL DEFAULT 0,
    gwp               DECIMAL(18,2) NOT NULL DEFAULT 0,
    claims_submitted  INT NOT NULL DEFAULT 0,
    claims_approved   INT NOT NULL DEFAULT 0,
    claims_rejected   INT NOT NULL DEFAULT 0,
    incurred_amount   DECIMAL(18,2) NOT NULL DEFAULT 0,
    updated_at        DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);
