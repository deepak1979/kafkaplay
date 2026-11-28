"""Thin read-only proxy over Apicurio's Confluent-compatible API, so the Angular
app can browse the governed schemas without needing CORS access to Apicurio itself
(Apicurio's own CORS config only allows a different default origin). Also merges in
the data-product governance metadata from data_product_catalog, since that's a
separate concern from the schema content itself (Apicurio's artifact-level
name/description/labels aren't exposed through the ccompat API at all).
"""
import json
import os

import requests
from fastapi import APIRouter, HTTPException
from sqlalchemy import text

from common.db import engine

router = APIRouter(prefix="/api/schemas", tags=["schemas"])

SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8080/apis/ccompat/v7")

GOVERNANCE_COLUMNS = (
    "business_owner, technical_owner, domain, classification, pii_fields, "
    "dq_rules_applied, compatibility_mode, retention_days, description"
)


def _governance_for(topic: str) -> dict | None:
    with engine.connect() as conn:
        row = conn.execute(
            text(f"SELECT {GOVERNANCE_COLUMNS} FROM data_product_catalog WHERE topic = :topic"), {"topic": topic}
        ).mappings().first()
    return dict(row) if row else None


@router.get("")
def list_schemas():
    resp = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects", timeout=10)
    resp.raise_for_status()
    subjects = sorted(resp.json())

    result = []
    for subject in subjects:
        latest = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions/latest", timeout=10)
        latest.raise_for_status()
        data = latest.json()
        topic = subject.removesuffix("-value")
        parts = topic.split(".")
        lob = parts[1] if len(parts) > 1 else None
        event_type = parts[2] if len(parts) > 2 else None
        result.append(
            {
                "subject": subject,
                "topic": topic,
                "lob": lob,
                "event_type": event_type,
                "schema_id": data["id"],
                "version": data["version"],
                "governance": _governance_for(topic),
            }
        )
    return result


@router.get("/{subject}")
def get_schema(subject: str):
    resp = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects/{subject}/versions/latest", timeout=10)
    if resp.status_code == 404:
        raise HTTPException(404, f"Subject '{subject}' not found in the registry")
    resp.raise_for_status()
    data = resp.json()
    topic = subject.removesuffix("-value")
    return {
        "subject": data["subject"],
        "version": data["version"],
        "schema_id": data["id"],
        "schema_type": data.get("schemaType", "JSON"),
        "schema": json.loads(data["schema"]),
        "governance": _governance_for(topic),
    }
