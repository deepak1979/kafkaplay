"""Standalone data-product catalog API - distinct in purpose from /api/schemas
(which proxies Apicurio for our own Angular UI). This is the documented, self-
contained contract a THIRD-PARTY consuming application or a governance tool is
meant to check before integrating with any of our 15 governed topics: it only
needs this API, never direct SQL or Apicurio access, and it never depends on
Apicurio being up (governance facts are served straight from our own database).
"""
from fastapi import APIRouter, HTTPException
from sqlalchemy import text

from common.db import engine

router = APIRouter(prefix="/api/catalog", tags=["catalog"])

COLUMNS = (
    "topic, subject, lob, event_type, entity_code, domain, business_owner, technical_owner, "
    "classification, pii_fields, dq_rules_applied, description, compatibility_mode, "
    "retention_days, updated_at"
)


@router.get("/topics")
def list_topics():
    """Every governed topic in the system, with its full data-product contract."""
    with engine.connect() as conn:
        rows = conn.execute(text(f"SELECT {COLUMNS} FROM data_product_catalog ORDER BY topic")).mappings().all()
    return list(rows)


@router.get("/topics/{topic}")
def get_topic(topic: str):
    """The data-product contract for one topic, by its exact Kafka topic name."""
    with engine.connect() as conn:
        row = conn.execute(
            text(f"SELECT {COLUMNS} FROM data_product_catalog WHERE topic = :topic"), {"topic": topic}
        ).mappings().first()
    if row is None:
        raise HTTPException(404, f"No catalog entry for topic '{topic}'")
    return dict(row)
