"""Generates one JSON Schema file per (LOB, event type) into ../schemas.
Every event shares a common envelope; the payload differs by event type, and for
quote-requested/policy-bound also by LOB (the lob_detail block).
"""
import json
import os

from common.domain import CLASSIFICATION_LEVELS, LOBS, EVENT_TYPES, LOB_DETAIL_FIELDS

OUT_DIR = os.path.join(os.path.dirname(__file__), "..", "schemas")

ENVELOPE = {
    "event_id": {"type": "string", "format": "uuid"},
    "event_type": {"type": "string"},
    "event_version": {"type": "integer"},
    "occurred_at": {"type": "string", "format": "date-time"},
    "source_system": {"type": "string"},
    "lob": {"type": "string", "enum": LOBS},
    "correlation_id": {"type": "string", "format": "uuid"},
}
ENVELOPE_REQUIRED = list(ENVELOPE.keys())

# Added after computing ENVELOPE_REQUIRED above, deliberately left OPTIONAL (not in
# the required list) so this remains a BACKWARD-compatible schema change: existing
# consumers/messages without this field stay valid. Every producer populates it on
# every new message regardless - see common/kafka_io.py new_envelope().
ENVELOPE["data_classification"] = {"type": "string", "enum": CLASSIFICATION_LEVELS}


def lob_detail_schema(lob: str) -> dict:
    props = {}
    for field, jtype in LOB_DETAIL_FIELDS[lob].items():
        props[field] = {"type": jtype}
    return {
        "type": "object",
        "properties": props,
        "required": list(props.keys()),
        "additionalProperties": False,
    }


def payload_for(lob: str, event_type: str) -> dict:
    if event_type == "quote-requested":
        return {
            "quote_id": {"type": "string", "format": "uuid"},
            "customer": {
                "type": "object",
                "properties": {
                    "full_name": {"type": "string"},
                    "email": {"type": "string", "format": "email"},
                    "phone": {"type": "string"},
                    "date_of_birth": {"type": "string", "format": "date"},
                },
                "required": ["full_name"],
            },
            "broker": {
                "type": ["object", "null"],
                "properties": {
                    "full_name": {"type": "string"},
                    "email": {"type": "string", "format": "email"},
                },
            },
            "lob_detail": lob_detail_schema(lob),
            "requested_at": {"type": "string", "format": "date-time"},
        }
    if event_type == "quote-priced":
        return {
            "quote_id": {"type": "string", "format": "uuid"},
            "premium_amount": {"type": "number"},
            "currency": {"type": "string"},
            "pricing_factors": {
                "type": "object",
                "properties": {
                    "base_rate": {"type": "number"},
                    "risk_score": {"type": "number"},
                    "loadings": {"type": "number"},
                },
            },
            "lob_detail": lob_detail_schema(lob),
            "status": {"type": "string", "enum": ["priced", "declined"]},
            "priced_at": {"type": "string", "format": "date-time"},
        }
    if event_type == "policy-bound":
        return {
            "policy_id": {"type": "string", "format": "uuid"},
            "policy_number": {"type": "string"},
            "quote_id": {"type": "string", "format": "uuid"},
            "premium_amount": {"type": "number"},
            "currency": {"type": "string"},
            "effective_date": {"type": "string", "format": "date"},
            "expiry_date": {"type": "string", "format": "date"},
            "lob_detail": lob_detail_schema(lob),
            "bound_at": {"type": "string", "format": "date-time"},
        }
    if event_type == "claim-submitted":
        return {
            "claim_id": {"type": "string", "format": "uuid"},
            "policy_id": {"type": "string", "format": "uuid"},
            "claim_amount": {"type": "number"},
            "description": {"type": "string"},
            "incident_date": {"type": "string", "format": "date"},
            "submitted_at": {"type": "string", "format": "date-time"},
        }
    if event_type == "claim-processed":
        return {
            "claim_id": {"type": "string", "format": "uuid"},
            "policy_id": {"type": "string", "format": "uuid"},
            "status": {"type": "string", "enum": ["approved", "rejected"]},
            "approved_amount": {"type": ["number", "null"]},
            "processed_at": {"type": "string", "format": "date-time"},
        }
    if event_type == "claim-paid":
        return {
            "payment_id": {"type": "string", "format": "uuid"},
            "claim_id": {"type": "string", "format": "uuid"},
            "policy_id": {"type": "string", "format": "uuid"},
            "amount": {"type": "number"},
            "payment_method": {"type": "string"},
            "status": {"type": "string", "enum": ["paid"]},
            "paid_at": {"type": "string", "format": "date-time"},
        }
    raise ValueError(event_type)


def build_schema(lob: str, event_type: str) -> dict:
    properties = dict(ENVELOPE)
    properties["payload"] = {"type": "object", "properties": payload_for(lob, event_type)}
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": f"insurance.{lob}.{event_type}.v1",
        "type": "object",
        "properties": properties,
        "required": ENVELOPE_REQUIRED + ["payload"],
        "additionalProperties": False,
    }


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    count = 0
    for lob in LOBS:
        for event_type in EVENT_TYPES:
            schema = build_schema(lob, event_type)
            fname = f"insurance.{lob}.{event_type}.v1.json"
            with open(os.path.join(OUT_DIR, fname), "w", encoding="utf-8") as f:
                json.dump(schema, f, indent=2)
            count += 1
    print(f"Generated {count} schema files in {os.path.abspath(OUT_DIR)}")


if __name__ == "__main__":
    main()
