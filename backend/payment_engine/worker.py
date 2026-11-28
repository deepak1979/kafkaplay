"""Payment Engine - the 4th interconnected domain, off Claim (mirrors how the
Policy Engine sits off Quote). Consumes claim-processed (all 3 LOBs); every
approved claim gets paid (no payment-failure simulation in this version - "all
approved claims are paid" is the explicit model). Rejected claims are logged
(for lineage/audit) but never get a payment.

claim.status moves submitted -> approved/rejected -> paid (approved only),
exactly the same shape as quote.status moving requested -> priced -> bound.
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy import text

from common.db import engine, log_event
from common.domain import LOBS, topic_name
from common.kafka_io import EventProducer, make_consumer, make_deserializer, new_envelope, schema_id_of

CONSUMER_NAME = "payment-engine"
PAYMENT_METHOD = "bank_transfer"

INSERT_PAYMENT = text(
    """
    INSERT INTO payment (payment_id, claim_id, policy_id, lob, amount, payment_method, status, correlation_id, paid_at)
    VALUES (:payment_id, :claim_id, :policy_id, :lob, :amount, :payment_method, 'paid', :correlation_id, :paid_at)
    """
)


def handle_claim_processed(envelope: dict, producer: EventProducer, topic: str, partition: int, offset: int, schema_id: int):
    lob = envelope["lob"]
    payload = envelope["payload"]
    now = datetime.now(timezone.utc)

    with engine.begin() as conn:
        # Log every claim-processed event this service sees, approved or rejected -
        # fills a real gap in the main lineage (nothing previously consumed this
        # terminal event), consistent with "every consumer logs every event".
        log_event(conn, envelope, topic, partition, offset, schema_id, CONSUMER_NAME)

        if payload["status"] != "approved":
            print(f"[payment-engine] {lob} claim {payload['claim_id']} was rejected, no payment")
            return

        # Idempotency guard: Kafka is at-least-once, so this exact message could be
        # redelivered (rebalance, restart before offset commit). Without this check a
        # redelivery would double-pay the same claim - unacceptable for a payment
        # domain specifically, unlike most other handlers in this codebase.
        if conn.execute(text("SELECT 1 FROM payment WHERE claim_id = :id"), {"id": payload["claim_id"]}).first():
            print(f"[payment-engine] {lob} claim {payload['claim_id']} already paid, skipping duplicate")
            return

        payment_id = str(uuid.uuid4())
        conn.execute(
            INSERT_PAYMENT,
            {
                "payment_id": payment_id,
                "claim_id": payload["claim_id"],
                "policy_id": payload["policy_id"],
                "lob": lob,
                "amount": payload["approved_amount"],
                "payment_method": PAYMENT_METHOD,
                "correlation_id": envelope["correlation_id"],
                "paid_at": now,
            },
        )
        conn.execute(
            text("UPDATE claim SET status = 'paid' WHERE claim_id = :id"), {"id": payload["claim_id"]}
        )

    paid_payload = {
        "payment_id": payment_id,
        "claim_id": payload["claim_id"],
        "policy_id": payload["policy_id"],
        "amount": payload["approved_amount"],
        "payment_method": PAYMENT_METHOD,
        "status": "paid",
        "paid_at": now.isoformat(),
    }
    paid_envelope = new_envelope(lob, "claim-paid", CONSUMER_NAME, envelope["correlation_id"], paid_payload)
    producer.publish(lob, "claim-paid", paid_envelope, key=payment_id)
    print(f"[payment-engine] {lob} claim {payload['claim_id']} paid {payload['approved_amount']} via {PAYMENT_METHOD}")


def main():
    topics = [topic_name(lob, "claim-processed") for lob in LOBS]
    consumer = make_consumer(topics, group_id="payment-engine")
    deserializer = make_deserializer()
    producer = EventProducer()
    print(f"[payment-engine] listening on {topics}")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print("[payment-engine] consumer error:", msg.error())
                continue
            schema_id = schema_id_of(msg.value())
            try:
                envelope = deserializer(msg.value(), None)
            except Exception as e:  # noqa: BLE001 - invalid/unparseable message -> DLQ, keep consuming
                print(f"[payment-engine] schema validation failed, routing to DLQ: {e}")
                producer.publish_dlq(msg.topic(), msg.value(), str(e))
                producer.flush()
                continue
            try:
                handle_claim_processed(envelope, producer, msg.topic(), msg.partition(), msg.offset(), schema_id)
                producer.flush()
            except Exception as e:  # noqa: BLE001 - demo worker: route to DLQ, keep consuming
                print(f"[payment-engine] FAILED to process {envelope.get('event_id')}: {e}")
                producer.publish_dlq(msg.topic(), msg.value(), str(e), key=envelope.get("event_id"))
                producer.flush()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
