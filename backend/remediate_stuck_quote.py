"""One-off manual remediation: the 2 rejects from quote_id 8c2c14ae... (UK) were
caused by the now-fixed consumer-restart race (not real data problems - the parent
quote-requested row existed moments later, just not yet at the time quote-priced/
policy-bound were first processed). Re-applies them from the raw layer, now that
the parent row genuinely exists, and marks the original rejects resolved.
"""
import json

from sqlalchemy import text

from common.db import entity_engine
from entity_confirmation.worker import confirm_policy_bound, confirm_quote_priced, refresh_gold

QUOTE_ID = "8C2C14AE-ECE3-447E-8CEA-16A13522564D"
ENTITY_CODE = "uk"
LOB = "liability"
LOB_FIELDS = ["coverage_limit", "occurrence_type", "deductible", "industry_class"]

engine = entity_engine(ENTITY_CODE)
with engine.connect() as conn:
    rows = conn.execute(
        text("SELECT event_type, raw_payload FROM raw_events WHERE correlation_id = :id ORDER BY id"),
        {"id": QUOTE_ID},
    ).mappings().all()

envelopes = {r["event_type"]: json.loads(r["raw_payload"]) for r in rows}

with engine.begin() as conn:
    confirm_quote_priced(conn, envelopes["quote-priced"])
    date_keys = confirm_policy_bound(conn, envelopes["policy-bound"], ENTITY_CODE, LOB_FIELDS)
    for dk in set(date_keys):
        refresh_gold(conn, dk, ENTITY_CODE, LOB)
    conn.execute(
        text(
            "UPDATE dq_rejects SET resolution_status = 'resolved', resolved_at = SYSUTCDATETIME() WHERE correlation_id = :id"
        ),
        {"id": QUOTE_ID},
    )

with engine.connect() as conn:
    status = conn.execute(text("SELECT status FROM stg_quote WHERE quote_id = :id"), {"id": QUOTE_ID}).scalar()
    print("stg_quote status now:", status)
