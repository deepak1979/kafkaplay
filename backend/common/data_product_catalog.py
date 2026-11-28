"""Single source of truth for data-product governance metadata: one entry per
(lob, event_type) - i.e. per governed topic/schema. Pushed to Apicurio (as artifact
name/description/labels) and to a SQL data_product_catalog table by separate
scripts, so both stay generated from the same facts rather than hand-duplicated.
"""
from .domain import CLASSIFICATION, ENTITY_LOB, ENTITY_NAMES, EVENT_TYPES, LOBS, topic_name

# Real, verified facts about this Kafka cluster/registry - not guessed.
RETENTION_DAYS = 7          # kafka/config/server.properties: log.retention.hours=168
# NONE: Apicurio 3.3.6's BACKWARD compatibility check for JSON Schema is broken in this
# build - it rejects a schema compared against an IDENTICAL copy of itself with "could
# not determine version" (HTTP 422). Verified via the ccompat /compatibility endpoint
# directly before concluding this; not a guess. Tried briefly, reverted on the user's
# explicit approval since it blocked all schema registration. Revisit if/when Apicurio
# fixes this, or if a different compatibility level avoids the bug.
COMPATIBILITY_MODE = "NONE"

# Which entity (and therefore which business owner) is accountable for each LOB.
LOB_TO_ENTITY = {lob: code for code, lob in ENTITY_LOB.items()}

TECHNICAL_OWNER = {
    "quote-requested": "front-office",
    "quote-priced": "pricing-engine",
    "policy-bound": "policy-engine",
    "claim-submitted": "front-office",
    "claim-processed": "claims-engine",
    "claim-paid": "payment-engine",
}

PII_FIELDS = {
    "quote-requested": [
        "payload.customer.full_name",
        "payload.customer.email",
        "payload.customer.phone",
        "payload.customer.date_of_birth",
        "payload.broker.full_name",
        "payload.broker.email",
    ],
}

DQ_RULES_APPLIED = {
    "quote-requested": "LOB-specific value rules (e.g. coverage_limit/sum_assured/property_value > 0, "
    "deductible < coverage_limit, term_years 1-40) - see common/dq_rules.py validate_lob_detail",
    "quote-priced": "premium_amount > 0; quote_must_exist (referential, retried before quarantine)",
    "policy-bound": "premium_amount > 0; effective_date <= expiry_date; quote_must_exist (referential, retried)",
    "claim-submitted": "claim_amount > 0; incident_date not in the future; policy_must_exist (referential, retried)",
    "claim-processed": "approved_amount > 0 and <= claim_amount when approved; claim_must_exist (referential, retried)",
    "claim-paid": "amount > 0; amount <= claim's approved_amount; claim must be approved; claim_must_exist (referential, retried)",
}

DESCRIPTION = {
    "quote-requested": "A broker or customer requests a new {lob} insurance quote (Layer 1, Front Office).",
    "quote-priced": "The Pricing Engine (Layer 2) has rated a previously requested {lob} quote.",
    "policy-bound": "The Core Policy Engine (Layer 3) has bound a {lob} policy from a priced quote.",
    "claim-submitted": "A claim has been submitted against an existing bound {lob} policy (Layer 1, Front Office).",
    "claim-processed": "The Claims Engine (Layer 3) has approved or rejected a submitted {lob} claim.",
    "claim-paid": "The Payment Engine (Layer 3) has paid an approved {lob} claim.",
}

DOMAIN = {lob: f"Insurance > {lob.title()}" for lob in LOBS}


def catalog_entries() -> list[dict]:
    """One dict per governed topic, every field populated from the facts above."""
    entries = []
    for lob in LOBS:
        entity_code = LOB_TO_ENTITY[lob]
        business_owner = f"{ENTITY_NAMES[entity_code]} - {lob.title()} Underwriting"
        for event_type in EVENT_TYPES:
            entries.append(
                {
                    "topic": topic_name(lob, event_type),
                    "subject": f"{topic_name(lob, event_type)}-value",
                    "lob": lob,
                    "event_type": event_type,
                    "entity_code": entity_code,
                    "domain": DOMAIN[lob],
                    "business_owner": business_owner,
                    "technical_owner": TECHNICAL_OWNER[event_type],
                    "classification": CLASSIFICATION[event_type],
                    "pii_fields": ", ".join(PII_FIELDS.get(event_type, [])) or None,
                    "dq_rules_applied": DQ_RULES_APPLIED[event_type],
                    "description": DESCRIPTION[event_type].format(lob=lob),
                    "compatibility_mode": COMPATIBILITY_MODE,
                    "retention_days": RETENTION_DAYS,
                }
            )
    return entries
