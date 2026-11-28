"""Layer 3 - Core Policy Engine.

Consumes quote-priced (all 3 LOBs) -> binds the policy, persists it, publishes
policy-bound. Claims processing is its own separate service - see
claims_engine/worker.py.
"""
import uuid
from datetime import date, datetime, timedelta, timezone

from sqlalchemy import text

from common.db import engine, log_event
from common.domain import LOBS, topic_name
from common.kafka_io import EventProducer, make_consumer, make_deserializer, new_envelope, schema_id_of

CONSUMER_NAME = "policy-engine"

SELECT_QUOTE = text("SELECT customer_id, broker_id FROM quote WHERE quote_id = :quote_id")

INSERT_POLICY = text(
    """
    INSERT INTO policy (policy_id, policy_number, quote_id, lob, customer_id, broker_id, status,
                         premium_amount, currency, effective_date, expiry_date, correlation_id, bound_at)
    VALUES (:policy_id, :policy_number, :quote_id, :lob, :customer_id, :broker_id, 'bound',
            :premium_amount, :currency, :effective_date, :expiry_date, :correlation_id, :bound_at)
    """
)


def handle_quote_priced(envelope: dict, producer: EventProducer, topic: str, partition: int, offset: int, schema_id: int):
    lob = envelope["lob"]
    payload = envelope["payload"]
    quote_id = payload["quote_id"]
    now = datetime.now(timezone.utc)
    policy_id = str(uuid.uuid4())
    policy_number = f"POL-{lob[:3].upper()}-{policy_id[:8].upper()}"

    with engine.begin() as conn:
        row = conn.execute(SELECT_QUOTE, {"quote_id": quote_id}).mappings().first()
        if row is None:
            print(f"[policy-engine] quote {quote_id} not found yet, skipping (will not retry in this demo)")
            log_event(conn, envelope, topic, partition, offset, schema_id, CONSUMER_NAME)
            return

        conn.execute(
            INSERT_POLICY,
            {
                "policy_id": policy_id,
                "policy_number": policy_number,
                "quote_id": quote_id,
                "lob": lob,
                "customer_id": row["customer_id"],
                "broker_id": row["broker_id"],
                "premium_amount": payload["premium_amount"],
                "currency": payload["currency"],
                "effective_date": date.today(),
                "expiry_date": date.today() + timedelta(days=365),
                "correlation_id": envelope["correlation_id"],
                "bound_at": now,
            },
        )
        conn.execute(text("UPDATE quote SET status = 'bound' WHERE quote_id = :quote_id"), {"quote_id": quote_id})
        log_event(conn, envelope, topic, partition, offset, schema_id, CONSUMER_NAME)

    bound_payload = {
        "policy_id": policy_id,
        "policy_number": policy_number,
        "quote_id": quote_id,
        "premium_amount": payload["premium_amount"],
        "currency": payload["currency"],
        "effective_date": date.today().isoformat(),
        "expiry_date": (date.today() + timedelta(days=365)).isoformat(),
        "lob_detail": payload["lob_detail"],
        "bound_at": now.isoformat(),
    }
    bound_envelope = new_envelope(lob, "policy-bound", CONSUMER_NAME, envelope["correlation_id"], bound_payload)
    producer.publish(lob, "policy-bound", bound_envelope, key=policy_id)
    print(f"[policy-engine] {lob} policy {policy_number} bound from quote {quote_id}")


def main():
    topics = [topic_name(lob, "quote-priced") for lob in LOBS]
    consumer = make_consumer(topics, group_id="policy-engine")
    deserializer = make_deserializer()
    producer = EventProducer()
    print(f"[policy-engine] listening on {topics}")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print("[policy-engine] consumer error:", msg.error())
                continue
            schema_id = schema_id_of(msg.value())
            try:
                envelope = deserializer(msg.value(), None)
            except Exception as e:  # noqa: BLE001 - invalid/unparseable message -> DLQ, keep consuming
                print(f"[policy-engine] schema validation failed, routing to DLQ: {e}")
                producer.publish_dlq(msg.topic(), msg.value(), str(e))
                producer.flush()
                continue
            try:
                handle_quote_priced(envelope, producer, msg.topic(), msg.partition(), msg.offset(), schema_id)
                producer.flush()
            except Exception as e:  # noqa: BLE001 - demo worker: route to DLQ, keep consuming
                print(f"[policy-engine] FAILED to process {envelope.get('event_id')}: {e}")
                producer.publish_dlq(msg.topic(), msg.value(), str(e), key=envelope.get("event_id"))
                producer.flush()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
