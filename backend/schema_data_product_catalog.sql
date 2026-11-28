-- Data product catalog: the same governance metadata pushed to Apicurio, also kept
-- queryable here as a lightweight "data product registry" - without standing up a
-- full catalog tool (DataHub/OpenMetadata/Atlas), which would be the real answer at
-- larger scale but is unwarranted infrastructure for this project.

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'data_product_catalog')
CREATE TABLE data_product_catalog (
    topic              VARCHAR(100) NOT NULL PRIMARY KEY,
    subject            VARCHAR(120) NOT NULL UNIQUE,
    lob                VARCHAR(20) NOT NULL,
    event_type         VARCHAR(50) NOT NULL,
    entity_code        VARCHAR(10) NOT NULL,
    domain             VARCHAR(100) NOT NULL,
    business_owner     VARCHAR(200) NOT NULL,
    technical_owner    VARCHAR(100) NOT NULL,
    classification     VARCHAR(20) NOT NULL,       -- 'Public' | 'Internal' | 'Confidential' | 'Restricted'
    pii_fields         NVARCHAR(1000) NULL,
    dq_rules_applied   NVARCHAR(1000) NOT NULL,
    description        NVARCHAR(500) NOT NULL,
    compatibility_mode VARCHAR(20) NOT NULL,
    retention_days     INT NOT NULL,
    updated_at         DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);
