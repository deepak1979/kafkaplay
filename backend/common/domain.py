"""Single source of truth for the insurance domain model: lines of business, event
types, topic naming, and the per-LOB "detail" fields carried on quotes/policies.
Used by the schema generator, the front-office/pricing/policy services, and the
Angular-facing API so the three never drift apart.
"""

LOBS = ["liability", "life", "property"]

EVENT_TYPES = [
    "quote-requested",
    "quote-priced",
    "policy-bound",
    "claim-submitted",
    "claim-processed",
    "claim-paid",
]

SCHEMA_VERSION = 1


def topic_name(lob: str, event_type: str) -> str:
    return f"insurance.{lob}.{event_type}.v{SCHEMA_VERSION}"


# Multi-entity raw landing layer: each legal entity owns exactly one LOB's data
# (per the user's stated assumption), consumes only that LOB's 5 topics, and lands
# every event untouched into its own database's raw_events table.
ENTITY_LOB = {
    "uk": "liability",
    "de": "life",
    "be": "property",
}

ENTITY_NAMES = {
    "uk": "UK Entity",
    "de": "Germany Entity",
    "be": "Belgium Entity",
}


def date_key_from_iso(iso_timestamp: str) -> int:
    """Converts an ISO8601 timestamp (as carried in every event payload) to the
    YYYYMMDD integer key used by dim_date / the data mart fact tables."""
    from datetime import datetime

    return int(datetime.fromisoformat(iso_timestamp).strftime("%Y%m%d"))


def dlq_topic_name(lob: str, event_type: str) -> str:
    return f"{topic_name(lob, event_type)}.dlq"


# Canonical classification per event type, deterministic (not per-message), so it
# can be embedded directly in every envelope with zero extra lookups by producers -
# a consumer (or governance tooling) can read it straight off the message, with no
# registry/catalog call needed. quote-requested carries direct customer PII
# (name/email/phone/DOB); every other event type only references parties by UUID.
CLASSIFICATION_LEVELS = ["Public", "Internal", "Confidential", "Restricted"]

CLASSIFICATION = {
    "quote-requested": "Confidential",
    "quote-priced": "Internal",
    "policy-bound": "Internal",
    "claim-submitted": "Internal",
    "claim-processed": "Internal",
    "claim-paid": "Internal",
}


# Per-LOB fields carried in the quote-requested / policy-bound "lob_detail" object.
# (type, json_schema_type) tuples kept simple on purpose - just enough to drive both
# the generated JSON Schemas and basic request validation in the front-office API.
LOB_DETAIL_FIELDS = {
    "liability": {
        "coverage_limit": "number",
        "occurrence_type": "string",  # 'occurrence' | 'claims-made'
        "deductible": "number",
        "industry_class": "string",
    },
    "life": {
        "sum_assured": "number",
        "term_years": "integer",
        "smoker": "boolean",
        "beneficiary_name": "string",
    },
    "property": {
        "property_address": "string",
        "property_value": "number",
        "construction_type": "string",
        "flood_zone": "boolean",
    },
}
