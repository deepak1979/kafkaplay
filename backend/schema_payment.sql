-- Payment domain: the 4th interconnected domain off Claim, mirroring how Policy is
-- off Quote (claim: submitted -> approved/rejected -> paid, same symmetry as
-- quote: requested -> priced -> bound). Only approved claims ever get a payment row.

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'payment')
CREATE TABLE payment (
    payment_id      UNIQUEIDENTIFIER PRIMARY KEY,
    claim_id        UNIQUEIDENTIFIER NOT NULL REFERENCES claim(claim_id),
    policy_id       UNIQUEIDENTIFIER NOT NULL REFERENCES policy(policy_id),
    lob             VARCHAR(20) NOT NULL,
    amount          DECIMAL(14,2) NOT NULL,
    payment_method  VARCHAR(30) NOT NULL,
    status          VARCHAR(20) NOT NULL,          -- 'paid'
    correlation_id  UNIQUEIDENTIFIER NOT NULL,
    paid_at         DATETIME2 NOT NULL,
    created_at      DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_payment_claim_id')
CREATE INDEX IX_payment_claim_id ON payment(claim_id);

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_payment_correlation')
CREATE INDEX IX_payment_correlation ON payment(correlation_id);
