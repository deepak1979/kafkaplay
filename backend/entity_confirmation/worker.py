"""Entity Confirmation - step 2 of the entity data/analytics track. One process per
entity (UK/DE/BE), subscribed to the SAME 5 topics entity_landing reads (its own
independent consumer group - confirmation does not depend on landing having run
first; both are separate consumers of the same immutable Kafka topics).

For each event: run the DQ rules in common/dq_rules.py (business-sense checks the
schema can't express, plus referential checks against this entity's own confirmed
tables). Pass -> upsert into stg_quote/stg_policy/stg_claim. Fail -> one row per
rule violation into dq_rejects; the event is NOT applied to the confirmed tables.

Usage: python -m entity_confirmation.worker <uk|de|be>
"""
import json
import sys
import time

from sqlalchemy import text

from common.db import entity_engine
from common.domain import ENTITY_LOB, ENTITY_NAMES, EVENT_TYPES, LOB_DETAIL_FIELDS, date_key_from_iso, topic_name
from common.dq_rules import RETRYABLE_RULES, VALIDATORS
from common.kafka_io import make_consumer, make_deserializer

REFERENTIAL_RETRY_DELAYS = [0.3, 0.8, 2.0]  # seconds; parent event may just not have landed yet

INSERT_REJECT = text(
    """
    INSERT INTO dq_rejects (event_id, event_type, entity_code, lob, correlation_id, rule_failed, rule_detail, raw_payload)
    VALUES (:event_id, :event_type, :entity_code, :lob, :correlation_id, :rule_failed, :rule_detail, :raw_payload)
    """
)


def quarantine(conn, envelope: dict, entity_code: str, failures: list[tuple[str, str]]):
    raw_payload = json.dumps(envelope)
    for rule, detail in failures:
        conn.execute(
            INSERT_REJECT,
            {
                "event_id": envelope["event_id"],
                "event_type": envelope["event_type"],
                "entity_code": entity_code,
                "lob": envelope["lob"],
                "correlation_id": envelope["correlation_id"],
                "rule_failed": rule,
                "rule_detail": detail,
                "raw_payload": raw_payload,
            },
        )


def confirm_quote_requested(conn, envelope: dict, entity_code: str, lob_fields: list[str]) -> int | None:
    payload = envelope["payload"]
    if conn.execute(text("SELECT 1 FROM stg_quote WHERE quote_id = :id"), {"id": payload["quote_id"]}).first():
        return None
    detail = payload["lob_detail"]
    date_key = date_key_from_iso(payload["requested_at"])
    cols = (
        ["quote_id", "entity_code", "lob", "status", "customer_name", "customer_email", "customer_phone",
         "broker_name", "broker_email"]
        + lob_fields
        + ["requested_at", "date_key", "last_event_id", "schema_version"]
    )
    broker = payload.get("broker") or {}
    params = {
        "quote_id": payload["quote_id"],
        "entity_code": entity_code,
        "lob": envelope["lob"],
        "status": "requested",
        "customer_name": payload["customer"]["full_name"],
        "customer_email": payload["customer"].get("email"),
        "customer_phone": payload["customer"].get("phone"),
        "broker_name": broker.get("full_name"),
        "broker_email": broker.get("email"),
        "requested_at": payload["requested_at"],
        "date_key": date_key,
        "last_event_id": envelope["event_id"],
        "schema_version": envelope["event_version"],
        **{f: detail[f] for f in lob_fields},
    }
    collist = ", ".join(cols)
    placeholders = ", ".join(f":{c}" for c in cols)
    conn.execute(text(f"INSERT INTO stg_quote ({collist}) VALUES ({placeholders})"), params)
    return date_key


def confirm_quote_priced(conn, envelope: dict):
    payload = envelope["payload"]
    conn.execute(
        text(
            """
            UPDATE stg_quote
            SET status = 'priced', premium_amount = :premium, priced_at = :priced_at,
                last_event_id = :event_id, schema_version = :version
            WHERE quote_id = :quote_id
            """
        ),
        {
            "premium": payload["premium_amount"],
            "priced_at": payload["priced_at"],
            "event_id": envelope["event_id"],
            "version": envelope["event_version"],
            "quote_id": payload["quote_id"],
        },
    )


def confirm_policy_bound(conn, envelope: dict, entity_code: str, lob_fields: list[str]) -> list[int]:
    payload = envelope["payload"]
    date_keys: list[int] = []
    if not conn.execute(text("SELECT 1 FROM stg_policy WHERE policy_id = :id"), {"id": payload["policy_id"]}).first():
        detail = payload["lob_detail"]
        date_key = date_key_from_iso(payload["bound_at"])
        date_keys.append(date_key)
        cols = (
            ["policy_id", "quote_id", "entity_code", "lob", "policy_number", "status", "premium_amount",
             "currency", "effective_date", "expiry_date"]
            + lob_fields
            + ["bound_at", "date_key", "last_event_id", "schema_version"]
        )
        params = {
            "policy_id": payload["policy_id"],
            "quote_id": payload["quote_id"],
            "entity_code": entity_code,
            "lob": envelope["lob"],
            "policy_number": payload["policy_number"],
            "status": "bound",
            "premium_amount": payload["premium_amount"],
            "currency": payload["currency"],
            "effective_date": payload["effective_date"],
            "expiry_date": payload["expiry_date"],
            "bound_at": payload["bound_at"],
            "date_key": date_key,
            "last_event_id": envelope["event_id"],
            "schema_version": envelope["event_version"],
            **{f: detail[f] for f in lob_fields},
        }
        collist = ", ".join(cols)
        placeholders = ", ".join(f":{c}" for c in cols)
        conn.execute(text(f"INSERT INTO stg_policy ({collist}) VALUES ({placeholders})"), params)

    quote_row = conn.execute(
        text("SELECT date_key FROM stg_quote WHERE quote_id = :id"), {"id": payload["quote_id"]}
    ).mappings().first()
    conn.execute(
        text(
            "UPDATE stg_quote SET status = 'bound', last_event_id = :event_id, schema_version = :version WHERE quote_id = :quote_id"
        ),
        {"event_id": envelope["event_id"], "version": envelope["event_version"], "quote_id": payload["quote_id"]},
    )
    if quote_row:
        date_keys.append(quote_row["date_key"])
    return date_keys


def confirm_claim_submitted(conn, envelope: dict, entity_code: str) -> int | None:
    payload = envelope["payload"]
    if conn.execute(text("SELECT 1 FROM stg_claim WHERE claim_id = :id"), {"id": payload["claim_id"]}).first():
        return None
    date_key = date_key_from_iso(payload["submitted_at"])
    conn.execute(
        text(
            """
            INSERT INTO stg_claim (claim_id, policy_id, entity_code, lob, status, claim_amount, description,
                                    incident_date, submitted_at, date_key, last_event_id, schema_version)
            VALUES (:claim_id, :policy_id, :entity_code, :lob, 'submitted', :claim_amount, :description,
                    :incident_date, :submitted_at, :date_key, :event_id, :version)
            """
        ),
        {
            "claim_id": payload["claim_id"],
            "policy_id": payload["policy_id"],
            "entity_code": entity_code,
            "lob": envelope["lob"],
            "claim_amount": payload["claim_amount"],
            "description": payload.get("description"),
            "incident_date": payload.get("incident_date"),
            "submitted_at": payload["submitted_at"],
            "date_key": date_key,
            "event_id": envelope["event_id"],
            "version": envelope["event_version"],
        },
    )
    return date_key


def confirm_claim_processed(conn, envelope: dict) -> int | None:
    payload = envelope["payload"]
    row = conn.execute(
        text("SELECT date_key FROM stg_claim WHERE claim_id = :id"), {"id": payload["claim_id"]}
    ).mappings().first()
    conn.execute(
        text(
            """
            UPDATE stg_claim
            SET status = :status, approved_amount = :approved_amount, processed_at = :processed_at,
                last_event_id = :event_id, schema_version = :version
            WHERE claim_id = :claim_id
            """
        ),
        {
            "status": payload["status"],
            "approved_amount": payload["approved_amount"],
            "processed_at": payload["processed_at"],
            "event_id": envelope["event_id"],
            "version": envelope["event_version"],
            "claim_id": payload["claim_id"],
        },
    )
    return row["date_key"] if row else None


def confirm_claim_paid(conn, envelope: dict, entity_code: str) -> int | None:
    payload = envelope["payload"]
    row = conn.execute(
        text("SELECT date_key FROM stg_claim WHERE claim_id = :id"), {"id": payload["claim_id"]}
    ).mappings().first()
    if conn.execute(text("SELECT 1 FROM stg_payment WHERE payment_id = :id"), {"id": payload["payment_id"]}).first():
        return row["date_key"] if row else None
    date_key = row["date_key"] if row else date_key_from_iso(payload["paid_at"])
    conn.execute(
        text(
            """
            INSERT INTO stg_payment (payment_id, claim_id, policy_id, entity_code, lob, amount, payment_method,
                                      status, date_key, paid_at, last_event_id, schema_version)
            VALUES (:payment_id, :claim_id, :policy_id, :entity_code, :lob, :amount, :payment_method,
                    :status, :date_key, :paid_at, :event_id, :version)
            """
        ),
        {
            "payment_id": payload["payment_id"],
            "claim_id": payload["claim_id"],
            "policy_id": payload["policy_id"],
            "entity_code": entity_code,
            "lob": envelope["lob"],
            "amount": payload["amount"],
            "payment_method": payload["payment_method"],
            "status": payload["status"],
            "date_key": date_key,
            "paid_at": payload["paid_at"],
            "event_id": envelope["event_id"],
            "version": envelope["event_version"],
        },
    )
    conn.execute(
        text("UPDATE stg_claim SET status = 'paid', last_event_id = :event_id WHERE claim_id = :id"),
        {"event_id": envelope["event_id"], "id": payload["claim_id"]},
    )
    return row["date_key"] if row else date_key


def refresh_gold(conn, date_key: int, entity_code: str, lob: str):
    quotes_requested = conn.execute(text("SELECT COUNT(*) FROM stg_quote WHERE date_key = :dk"), {"dk": date_key}).scalar()
    quotes_bound = conn.execute(
        text("SELECT COUNT(*) FROM stg_quote WHERE date_key = :dk AND status = 'bound'"), {"dk": date_key}
    ).scalar()
    policies_bound = conn.execute(text("SELECT COUNT(*) FROM stg_policy WHERE date_key = :dk"), {"dk": date_key}).scalar()
    gwp = conn.execute(text("SELECT ISNULL(SUM(premium_amount), 0) FROM stg_policy WHERE date_key = :dk"), {"dk": date_key}).scalar()
    claims_submitted = conn.execute(text("SELECT COUNT(*) FROM stg_claim WHERE date_key = :dk"), {"dk": date_key}).scalar()
    claims_approved = conn.execute(
        text("SELECT COUNT(*) FROM stg_claim WHERE date_key = :dk AND status = 'approved'"), {"dk": date_key}
    ).scalar()
    claims_rejected = conn.execute(
        text("SELECT COUNT(*) FROM stg_claim WHERE date_key = :dk AND status = 'rejected'"), {"dk": date_key}
    ).scalar()
    incurred = conn.execute(
        text("SELECT ISNULL(SUM(approved_amount), 0) FROM stg_claim WHERE date_key = :dk AND status IN ('approved', 'paid')"),
        {"dk": date_key},
    ).scalar()
    claims_paid = conn.execute(
        text("SELECT COUNT(*) FROM stg_claim WHERE date_key = :dk AND status = 'paid'"), {"dk": date_key}
    ).scalar()
    payments_total = conn.execute(
        text("SELECT ISNULL(SUM(amount), 0) FROM stg_payment WHERE date_key = :dk"), {"dk": date_key}
    ).scalar()

    params = {
        "date_key": date_key,
        "entity_code": entity_code,
        "lob": lob,
        "quotes_requested": quotes_requested,
        "quotes_bound": quotes_bound,
        "policies_bound": policies_bound,
        "gwp": gwp,
        "claims_submitted": claims_submitted,
        "claims_approved": claims_approved,
        "claims_rejected": claims_rejected,
        "incurred_amount": incurred,
        "claims_paid": claims_paid,
        "payments_total": payments_total,
    }
    if conn.execute(text("SELECT 1 FROM gold_daily_summary WHERE date_key = :dk"), {"dk": date_key}).first():
        conn.execute(
            text(
                """
                UPDATE gold_daily_summary
                SET quotes_requested = :quotes_requested, quotes_bound = :quotes_bound,
                    policies_bound = :policies_bound, gwp = :gwp, claims_submitted = :claims_submitted,
                    claims_approved = :claims_approved, claims_rejected = :claims_rejected,
                    incurred_amount = :incurred_amount, claims_paid = :claims_paid,
                    payments_total = :payments_total, updated_at = SYSUTCDATETIME()
                WHERE date_key = :date_key
                """
            ),
            params,
        )
    else:
        conn.execute(
            text(
                """
                INSERT INTO gold_daily_summary
                    (date_key, entity_code, lob, quotes_requested, quotes_bound, policies_bound, gwp,
                     claims_submitted, claims_approved, claims_rejected, incurred_amount,
                     claims_paid, payments_total)
                VALUES
                    (:date_key, :entity_code, :lob, :quotes_requested, :quotes_bound, :policies_bound, :gwp,
                     :claims_submitted, :claims_approved, :claims_rejected, :incurred_amount,
                     :claims_paid, :payments_total)
                """
            ),
            params,
        )


def handle(envelope: dict, entity_code: str, lob: str, lob_fields: list[str], engine):
    event_type = envelope["event_type"]
    validator = VALIDATORS[event_type]

    failures: list[tuple[str, str]] = []
    for attempt, delay in enumerate([0.0] + REFERENTIAL_RETRY_DELAYS):
        if delay:
            time.sleep(delay)
        with engine.connect() as conn:
            failures = validator(envelope["payload"], envelope["lob"], conn)
        if not failures or not all(rule in RETRYABLE_RULES for rule, _ in failures):
            break

    with engine.begin() as conn:
        if failures:
            quarantine(conn, envelope, entity_code, failures)
            return

        affected_date_keys: list[int] = []
        if event_type == "quote-requested":
            dk = confirm_quote_requested(conn, envelope, entity_code, lob_fields)
            if dk is not None:
                affected_date_keys.append(dk)
        elif event_type == "quote-priced":
            confirm_quote_priced(conn, envelope)
        elif event_type == "policy-bound":
            affected_date_keys.extend(confirm_policy_bound(conn, envelope, entity_code, lob_fields))
        elif event_type == "claim-submitted":
            dk = confirm_claim_submitted(conn, envelope, entity_code)
            if dk is not None:
                affected_date_keys.append(dk)
        elif event_type == "claim-processed":
            dk = confirm_claim_processed(conn, envelope)
            if dk is not None:
                affected_date_keys.append(dk)
        elif event_type == "claim-paid":
            dk = confirm_claim_paid(conn, envelope, entity_code)
            if dk is not None:
                affected_date_keys.append(dk)

        for dk in set(affected_date_keys):
            refresh_gold(conn, dk, entity_code, lob)


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in ENTITY_LOB:
        print(f"Usage: python -m entity_confirmation.worker <{'|'.join(ENTITY_LOB.keys())}>")
        sys.exit(1)

    entity_code = sys.argv[1]
    lob = ENTITY_LOB[entity_code]
    lob_fields = list(LOB_DETAIL_FIELDS[lob].keys())
    entity_name = ENTITY_NAMES[entity_code]
    engine = entity_engine(entity_code)

    topics = [topic_name(lob, event_type) for event_type in EVENT_TYPES]
    consumer = make_consumer(topics, group_id=f"entity-{entity_code}-confirm")
    deserializer = make_deserializer()
    print(f"[confirm-{entity_code}] {entity_name} (LOB={lob}) listening on {topics}")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[confirm-{entity_code}] consumer error:", msg.error())
                continue
            try:
                envelope = deserializer(msg.value(), None)
            except Exception as e:  # noqa: BLE001 - demo worker: log and keep consuming
                print(f"[confirm-{entity_code}] skipping unparseable message: {e}")
                continue
            try:
                handle(envelope, entity_code, lob, lob_fields, engine)
            except Exception as e:  # noqa: BLE001 - demo worker: log and keep consuming
                print(f"[confirm-{entity_code}] FAILED to confirm {envelope.get('event_id')}: {e}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
