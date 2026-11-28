"""Seeds/refreshes data_product_catalog from common/data_product_catalog.py - the
same source of truth pushed to Apicurio, so the two never drift independently.
Re-runnable: upserts by topic.
"""
from sqlalchemy import text

from common.data_product_catalog import catalog_entries
from common.db import engine

UPSERT = text(
    """
    IF EXISTS (SELECT 1 FROM data_product_catalog WHERE topic = :topic)
        UPDATE data_product_catalog
        SET subject = :subject, lob = :lob, event_type = :event_type, entity_code = :entity_code,
            domain = :domain, business_owner = :business_owner, technical_owner = :technical_owner,
            classification = :classification, pii_fields = :pii_fields, dq_rules_applied = :dq_rules_applied,
            description = :description, compatibility_mode = :compatibility_mode, retention_days = :retention_days,
            updated_at = SYSUTCDATETIME()
        WHERE topic = :topic
    ELSE
        INSERT INTO data_product_catalog
            (topic, subject, lob, event_type, entity_code, domain, business_owner, technical_owner,
             classification, pii_fields, dq_rules_applied, description, compatibility_mode, retention_days)
        VALUES
            (:topic, :subject, :lob, :event_type, :entity_code, :domain, :business_owner, :technical_owner,
             :classification, :pii_fields, :dq_rules_applied, :description, :compatibility_mode, :retention_days)
    """
)

entries = catalog_entries()
with engine.begin() as conn:
    for entry in entries:
        conn.execute(UPSERT, entry)

print(f"Seeded/refreshed {len(entries)} rows in data_product_catalog.")
