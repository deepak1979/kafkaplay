"""Pushes governance metadata (name, description, labels) onto every registered
schema artifact via Apicurio's native v3 API - the Confluent-compat API we use for
day-to-day schema registration doesn't expose this, so this is a separate, one-off/
re-runnable call per artifact.
"""
import os

import requests

from common.data_product_catalog import catalog_entries

REGISTRY_BASE = os.environ.get("SCHEMA_REGISTRY_NATIVE_URL", "http://localhost:8080/apis/registry/v3")

for entry in catalog_entries():
    subject = entry["subject"]
    title = f"{entry['lob'].title()} - {entry['event_type'].replace('-', ' ').title()}"
    labels = {
        "domain": entry["domain"],
        "business_owner": entry["business_owner"],
        "technical_owner": entry["technical_owner"],
        "classification": entry["classification"],
        "retention_days": str(entry["retention_days"]),
        "compatibility_mode": entry["compatibility_mode"],
        "entity_code": entry["entity_code"],
        "lob": entry["lob"],
        "event_type": entry["event_type"],
    }
    if entry["pii_fields"]:
        labels["pii_fields"] = entry["pii_fields"]

    resp = requests.put(
        f"{REGISTRY_BASE}/groups/default/artifacts/{subject}",
        json={"name": title, "description": entry["description"], "labels": labels},
        timeout=10,
    )
    resp.raise_for_status()
    print(f"Updated metadata for {subject}")

print(f"Done: {len(catalog_entries())} schema artifacts enriched with governance metadata.")
