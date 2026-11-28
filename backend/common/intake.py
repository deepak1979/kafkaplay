"""Shared quote/claim intake logic - the governed Kafka publish path used by both
the single-submission front-office API and the batch generator, so batch-generated
data goes through exactly the same pipeline as a real user submission.
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy import text

from .db import engine
from .domain import LOB_DETAIL_FIELDS, LOBS
from .kafka_io import EventProducer, new_envelope


def submit_quote(producer: EventProducer, lob: str, customer: dict, broker: dict | None, lob_detail: dict) -> str:
    if lob not in LOBS:
        raise ValueError(f"Unknown LOB '{lob}'. Must be one of {LOBS}")
    expected_fields = set(LOB_DETAIL_FIELDS[lob].keys())
    if set(lob_detail.keys()) != expected_fields:
        raise ValueError(f"lob_detail for '{lob}' must have exactly these fields: {sorted(expected_fields)}")

    quote_id = str(uuid.uuid4())
    requested_at = datetime.now(timezone.utc).isoformat()
    payload = {
        "quote_id": quote_id,
        "customer": {k: v for k, v in customer.items() if v is not None},
        "broker": ({k: v for k, v in broker.items() if v is not None} if broker else None),
        "lob_detail": lob_detail,
        "requested_at": requested_at,
    }
    envelope = new_envelope(lob, "quote-requested", "front-office", quote_id, payload)
    producer.publish(lob, "quote-requested", envelope, key=quote_id)
    return quote_id


def lookup_policy_lob(policy_id: str) -> str | None:
    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT lob FROM policy WHERE policy_id = :pid"), {"pid": policy_id}
        ).mappings().first()
    return row["lob"] if row else None


def submit_claim(
    producer: EventProducer, policy_id: str, claim_amount: float, description: str | None, incident_date: str | None
) -> tuple[str, str]:
    lob = lookup_policy_lob(policy_id)
    if lob is None:
        raise ValueError(f"Policy {policy_id} not found")

    claim_id = str(uuid.uuid4())
    submitted_at = datetime.now(timezone.utc).isoformat()
    payload = {
        "claim_id": claim_id,
        "policy_id": policy_id,
        "claim_amount": claim_amount,
        "submitted_at": submitted_at,
    }
    if description is not None:
        payload["description"] = description
    if incident_date is not None:
        payload["incident_date"] = incident_date

    envelope = new_envelope(lob, "claim-submitted", "front-office", claim_id, payload)
    producer.publish(lob, "claim-submitted", envelope, key=claim_id)
    return claim_id, lob
