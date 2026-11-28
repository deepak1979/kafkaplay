"""Data Mart Loader - a dedicated consumer that feeds the dimensional data mart
(fact_quote / fact_policy / fact_claim + the dm_agg_summary rollup) in real time
from the SAME governed Kafka events the operational services consume, so the RT
Operations DB cockpit never has to touch the OLTP tables directly.

Subscribes to every quote/policy/claim topic across all 3 LOBs (15 topics).
"""
from datetime import datetime, timezone

from sqlalchemy import text

from common.db import engine
from common.domain import EVENT_TYPES, LOBS, date_key_from_iso, topic_name
from common.kafka_io import make_consumer, make_deserializer, schema_id_of

CONSUMER_NAME = "datamart-loader"

_lob_key_cache: dict[str, int] | None = None


def lob_key(conn, lob_name: str) -> int:
    global _lob_key_cache
    if _lob_key_cache is None:
        _lob_key_cache = {
            row["lob_name"]: row["lob_key"] for row in conn.execute(text("SELECT lob_key, lob_name FROM dim_lob")).mappings()
        }
    return _lob_key_cache[lob_name]


def refresh_agg(conn, date_key: int, lkey: int, entity_type: str):
    table = {"quote": "fact_quote", "policy": "fact_policy", "claim": "fact_claim", "payment": "fact_payment"}[
        entity_type
    ]
    amount_col = {
        "quote": "premium_amount",
        "policy": "premium_amount",
        "claim": "claim_amount",
        "payment": "amount",
    }[entity_type]
    conn.execute(
        text("DELETE FROM dm_agg_summary WHERE date_key = :dk AND lob_key = :lk AND entity_type = :et"),
        {"dk": date_key, "lk": lkey, "et": entity_type},
    )
    conn.execute(
        text(
            f"""
            INSERT INTO dm_agg_summary (date_key, lob_key, entity_type, status, record_count, amount_sum)
            SELECT :dk, :lk, :et, status, COUNT(*), ISNULL(SUM({amount_col}), 0)
            FROM {table}
            WHERE date_key = :dk AND lob_key = :lk
            GROUP BY status
            """
        ),
        {"dk": date_key, "lk": lkey, "et": entity_type},
    )
    # claims also contribute an "approved_amount" rollup, kept as its own status bucket
    # ('incurred') so the cockpit can read incurred-loss separately from claim counts.
    if entity_type == "claim":
        conn.execute(
            text("DELETE FROM dm_agg_summary WHERE date_key = :dk AND lob_key = :lk AND entity_type = 'claim' AND status = 'incurred'"),
            {"dk": date_key, "lk": lkey},
        )
        conn.execute(
            text(
                """
                INSERT INTO dm_agg_summary (date_key, lob_key, entity_type, status, record_count, amount_sum)
                SELECT :dk, :lk, 'claim', 'incurred', COUNT(*), ISNULL(SUM(approved_amount), 0)
                FROM fact_claim
                WHERE date_key = :dk AND lob_key = :lk AND status IN ('approved', 'paid')
                GROUP BY date_key
                """
            ),
            {"dk": date_key, "lk": lkey},
        )


def handle_quote_requested(envelope: dict, conn):
    lob = envelope["lob"]
    payload = envelope["payload"]
    dk = date_key_from_iso(payload["requested_at"])
    lk = lob_key(conn, lob)
    exists = conn.execute(text("SELECT 1 FROM fact_quote WHERE quote_id = :id"), {"id": payload["quote_id"]}).first()
    if not exists:
        conn.execute(
            text(
                """
                INSERT INTO fact_quote (quote_id, date_key, lob_key, status, premium_amount, requested_at)
                VALUES (:quote_id, :dk, :lk, 'requested', NULL, :requested_at)
                """
            ),
            {"quote_id": payload["quote_id"], "dk": dk, "lk": lk, "requested_at": payload["requested_at"]},
        )
        refresh_agg(conn, dk, lk, "quote")


def handle_quote_priced(envelope: dict, conn):
    lob = envelope["lob"]
    payload = envelope["payload"]
    lk = lob_key(conn, lob)
    row = conn.execute(text("SELECT date_key FROM fact_quote WHERE quote_id = :id"), {"id": payload["quote_id"]}).mappings().first()
    dk = row["date_key"] if row else date_key_from_iso(payload["priced_at"])
    if row:
        conn.execute(
            text("UPDATE fact_quote SET status = 'priced', premium_amount = :amt, updated_at = SYSUTCDATETIME() WHERE quote_id = :id"),
            {"amt": payload["premium_amount"], "id": payload["quote_id"]},
        )
    else:
        conn.execute(
            text(
                """
                INSERT INTO fact_quote (quote_id, date_key, lob_key, status, premium_amount, requested_at)
                VALUES (:quote_id, :dk, :lk, 'priced', :amt, :priced_at)
                """
            ),
            {"quote_id": payload["quote_id"], "dk": dk, "lk": lk, "amt": payload["premium_amount"], "priced_at": payload["priced_at"]},
        )
    refresh_agg(conn, dk, lk, "quote")


def handle_policy_bound(envelope: dict, conn):
    lob = envelope["lob"]
    payload = envelope["payload"]
    lk = lob_key(conn, lob)
    dk = date_key_from_iso(payload["bound_at"])
    exists = conn.execute(text("SELECT 1 FROM fact_policy WHERE policy_id = :id"), {"id": payload["policy_id"]}).first()
    if not exists:
        conn.execute(
            text(
                """
                INSERT INTO fact_policy (policy_id, quote_id, date_key, lob_key, status, premium_amount, bound_at)
                VALUES (:policy_id, :quote_id, :dk, :lk, 'bound', :amt, :bound_at)
                """
            ),
            {
                "policy_id": payload["policy_id"],
                "quote_id": payload["quote_id"],
                "dk": dk,
                "lk": lk,
                "amt": payload["premium_amount"],
                "bound_at": payload["bound_at"],
            },
        )
        refresh_agg(conn, dk, lk, "policy")

    quote_row = conn.execute(text("SELECT date_key FROM fact_quote WHERE quote_id = :id"), {"id": payload["quote_id"]}).mappings().first()
    if quote_row:
        conn.execute(
            text("UPDATE fact_quote SET status = 'bound', updated_at = SYSUTCDATETIME() WHERE quote_id = :id"),
            {"id": payload["quote_id"]},
        )
        refresh_agg(conn, quote_row["date_key"], lk, "quote")


def handle_claim_submitted(envelope: dict, conn):
    lob = envelope["lob"]
    payload = envelope["payload"]
    lk = lob_key(conn, lob)
    dk = date_key_from_iso(payload["submitted_at"])
    exists = conn.execute(text("SELECT 1 FROM fact_claim WHERE claim_id = :id"), {"id": payload["claim_id"]}).first()
    if not exists:
        conn.execute(
            text(
                """
                INSERT INTO fact_claim (claim_id, policy_id, date_key, lob_key, status, claim_amount, approved_amount, submitted_at)
                VALUES (:claim_id, :policy_id, :dk, :lk, 'submitted', :amt, NULL, :submitted_at)
                """
            ),
            {
                "claim_id": payload["claim_id"],
                "policy_id": payload["policy_id"],
                "dk": dk,
                "lk": lk,
                "amt": payload["claim_amount"],
                "submitted_at": payload["submitted_at"],
            },
        )
        refresh_agg(conn, dk, lk, "claim")


def handle_claim_processed(envelope: dict, conn):
    lob = envelope["lob"]
    payload = envelope["payload"]
    lk = lob_key(conn, lob)
    row = conn.execute(text("SELECT date_key FROM fact_claim WHERE claim_id = :id"), {"id": payload["claim_id"]}).mappings().first()
    dk = row["date_key"] if row else date_key_from_iso(payload["processed_at"])
    conn.execute(
        text(
            """
            UPDATE fact_claim
            SET status = :status, approved_amount = :approved_amount, processed_at = :processed_at, updated_at = SYSUTCDATETIME()
            WHERE claim_id = :id
            """
        ),
        {
            "status": payload["status"],
            "approved_amount": payload["approved_amount"],
            "processed_at": payload["processed_at"],
            "id": payload["claim_id"],
        },
    )
    refresh_agg(conn, dk, lk, "claim")


def handle_claim_paid(envelope: dict, conn):
    lob = envelope["lob"]
    payload = envelope["payload"]
    lk = lob_key(conn, lob)
    dk = date_key_from_iso(payload["paid_at"])
    if not conn.execute(text("SELECT 1 FROM fact_payment WHERE payment_id = :id"), {"id": payload["payment_id"]}).first():
        conn.execute(
            text(
                """
                INSERT INTO fact_payment (payment_id, claim_id, date_key, lob_key, status, amount, paid_at)
                VALUES (:payment_id, :claim_id, :dk, :lk, :status, :amount, :paid_at)
                """
            ),
            {
                "payment_id": payload["payment_id"],
                "claim_id": payload["claim_id"],
                "dk": dk,
                "lk": lk,
                "status": payload["status"],
                "amount": payload["amount"],
                "paid_at": payload["paid_at"],
            },
        )
        refresh_agg(conn, dk, lk, "payment")

    claim_row = conn.execute(
        text("SELECT date_key FROM fact_claim WHERE claim_id = :id"), {"id": payload["claim_id"]}
    ).mappings().first()
    if claim_row:
        conn.execute(
            text("UPDATE fact_claim SET status = 'paid', updated_at = SYSUTCDATETIME() WHERE claim_id = :id"),
            {"id": payload["claim_id"]},
        )
        refresh_agg(conn, claim_row["date_key"], lk, "claim")


HANDLERS = {
    "quote-requested": handle_quote_requested,
    "quote-priced": handle_quote_priced,
    "policy-bound": handle_policy_bound,
    "claim-submitted": handle_claim_submitted,
    "claim-processed": handle_claim_processed,
    "claim-paid": handle_claim_paid,
}


def main():
    topics = [topic_name(lob, event_type) for lob in LOBS for event_type in EVENT_TYPES]
    # "earliest" (the default) is the right choice here, unlike claims-engine's split: every
    # handler above is an idempotent upsert (check-exists-then-insert-or-update), so replaying
    # the whole history on this brand-new consumer group is safe and in fact exactly what we
    # want - a full backfill of the mart from everything that's happened so far, then staying
    # live from here on.
    consumer = make_consumer(topics, group_id="datamart-loader")
    deserializer = make_deserializer()
    print(f"[datamart-loader] listening on {len(topics)} topics")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print("[datamart-loader] consumer error:", msg.error())
                continue
            try:
                envelope = deserializer(msg.value(), None)
            except Exception as e:  # noqa: BLE001 - demo loader: log and keep consuming
                print(f"[datamart-loader] skipping unparseable message: {e}")
                continue
            handler = HANDLERS.get(envelope["event_type"])
            if handler is None:
                continue
            try:
                with engine.begin() as conn:
                    handler(envelope, conn)
            except Exception as e:  # noqa: BLE001 - demo loader: log and keep consuming
                print(f"[datamart-loader] FAILED to process {envelope.get('event_id')}: {e}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
