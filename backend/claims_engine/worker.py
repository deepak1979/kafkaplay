"""Claims Engine - split out from the Core Policy Engine so claims processing is
its own service in the lineage (previously handled inline by policy-engine).

Consumes claim-submitted (all 3 LOBs) -> persists + processes the claim against
its policy, publishes claim-processed.
"""
import random
from datetime import datetime, timezone

from common.db import engine, log_event
from common.domain import LOBS, topic_name
from common.kafka_io import EventProducer, make_consumer, make_deserializer, new_envelope, schema_id_of
from sqlalchemy import text

CONSUMER_NAME = "claims-engine"
CLAIM_AUTO_APPROVE_LIMIT = 50_000.0

INSERT_CLAIM = text(
    """
    INSERT INTO claim (claim_id, claim_number, policy_id, lob, status, claim_amount, approved_amount,
                        description, incident_date, correlation_id, submitted_at, processed_at)
    VALUES (:claim_id, :claim_number, :policy_id, :lob, :status, :claim_amount, :approved_amount,
            :description, :incident_date, :correlation_id, :submitted_at, :processed_at)
    """
)


def handle_claim_submitted(envelope: dict, producer: EventProducer, topic: str, partition: int, offset: int, schema_id: int):
    lob = envelope["lob"]
    payload = envelope["payload"]
    claim_id = payload["claim_id"]
    policy_id = payload["policy_id"]
    claim_amount = float(payload["claim_amount"])
    now = datetime.now(timezone.utc)

    approved = claim_amount <= CLAIM_AUTO_APPROVE_LIMIT
    status = "approved" if approved else "rejected"
    approved_amount = round(claim_amount * random.uniform(0.85, 1.0), 2) if approved else None
    claim_number = f"CLM-{lob[:3].upper()}-{claim_id[:8].upper()}"

    with engine.begin() as conn:
        conn.execute(
            INSERT_CLAIM,
            {
                "claim_id": claim_id,
                "claim_number": claim_number,
                "policy_id": policy_id,
                "lob": lob,
                "status": status,
                "claim_amount": claim_amount,
                "approved_amount": approved_amount,
                "description": payload.get("description"),
                "incident_date": payload.get("incident_date"),
                "correlation_id": envelope["correlation_id"],
                "submitted_at": payload["submitted_at"],
                "processed_at": now,
            },
        )
        log_event(conn, envelope, topic, partition, offset, schema_id, CONSUMER_NAME)

    processed_payload = {
        "claim_id": claim_id,
        "policy_id": policy_id,
        "status": status,
        "approved_amount": approved_amount,
        "processed_at": now.isoformat(),
    }
    processed_envelope = new_envelope(lob, "claim-processed", CONSUMER_NAME, envelope["correlation_id"], processed_payload)
    producer.publish(lob, "claim-processed", processed_envelope, key=claim_id)
    print(f"[claims-engine] {lob} claim {claim_number} {status}")


def main():
    topics = [topic_name(lob, "claim-submitted") for lob in LOBS]
    # "latest": this is a brand-new consumer group carved out of policy-engine, which already
    # processed everything published so far under its own group - don't replay that history
    # (and resulting duplicate-key DLQ noise) under this new group's first run. Harmless on every
    # later restart too, since Kafka then resumes from this group's own committed offsets.
    consumer = make_consumer(topics, group_id="claims-engine", auto_offset_reset="latest")
    deserializer = make_deserializer()
    producer = EventProducer()
    print(f"[claims-engine] listening on {topics}")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print("[claims-engine] consumer error:", msg.error())
                continue
            schema_id = schema_id_of(msg.value())
            try:
                envelope = deserializer(msg.value(), None)
            except Exception as e:  # noqa: BLE001 - invalid/unparseable message -> DLQ, keep consuming
                print(f"[claims-engine] schema validation failed, routing to DLQ: {e}")
                producer.publish_dlq(msg.topic(), msg.value(), str(e))
                producer.flush()
                continue
            try:
                handle_claim_submitted(envelope, producer, msg.topic(), msg.partition(), msg.offset(), schema_id)
                producer.flush()
            except Exception as e:  # noqa: BLE001 - demo worker: route to DLQ, keep consuming
                print(f"[claims-engine] FAILED to process {envelope.get('event_id')}: {e}")
                producer.publish_dlq(msg.topic(), msg.value(), str(e), key=envelope.get("event_id"))
                producer.flush()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
