"""Layer 2 - Pricing Engine.

Consumes quote-requested events (all 3 LOB topics), creates the party + quote rows
(the quote row is first persisted here, already priced), and publishes quote-priced.
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy import text

from common.db import engine, log_event
from common.domain import LOBS, topic_name
from common.kafka_io import EventProducer, make_consumer, make_deserializer, schema_id_of, new_envelope
from common.rating import rate_quote

CONSUMER_NAME = "pricing-engine"

INSERT_PARTY = text(
    """
    INSERT INTO party (party_id, party_type, full_name, email, phone, date_of_birth)
    VALUES (:party_id, :party_type, :full_name, :email, :phone, :date_of_birth)
    """
)

INSERT_QUOTE = text(
    """
    INSERT INTO quote (quote_id, lob, customer_id, broker_id, status, premium_amount, currency,
                        correlation_id, requested_at, priced_at)
    VALUES (:quote_id, :lob, :customer_id, :broker_id, 'priced', :premium_amount, :currency,
            :correlation_id, :requested_at, :priced_at)
    """
)

INSERT_DETAIL = {
    "liability": text(
        """
        INSERT INTO quote_liability_detail (quote_id, coverage_limit, occurrence_type, deductible, industry_class)
        VALUES (:quote_id, :coverage_limit, :occurrence_type, :deductible, :industry_class)
        """
    ),
    "life": text(
        """
        INSERT INTO quote_life_detail (quote_id, sum_assured, term_years, smoker, beneficiary_name)
        VALUES (:quote_id, :sum_assured, :term_years, :smoker, :beneficiary_name)
        """
    ),
    "property": text(
        """
        INSERT INTO quote_property_detail (quote_id, property_address, property_value, construction_type, flood_zone)
        VALUES (:quote_id, :property_address, :property_value, :construction_type, :flood_zone)
        """
    ),
}


def handle(envelope: dict, producer: EventProducer, topic: str, partition: int, offset: int, schema_id: int):
    lob = envelope["lob"]
    payload = envelope["payload"]
    quote_id = payload["quote_id"]
    customer = payload["customer"]
    broker = payload.get("broker")
    detail = payload["lob_detail"]

    premium, pricing_factors = rate_quote(lob, detail)
    now = datetime.now(timezone.utc).isoformat()

    customer_id = str(uuid.uuid4())
    broker_id = str(uuid.uuid4()) if broker else None

    with engine.begin() as conn:
        conn.execute(
            INSERT_PARTY,
            {
                "party_id": customer_id,
                "party_type": "customer",
                "full_name": customer["full_name"],
                "email": customer.get("email"),
                "phone": customer.get("phone"),
                "date_of_birth": customer.get("date_of_birth"),
            },
        )
        if broker:
            conn.execute(
                INSERT_PARTY,
                {
                    "party_id": broker_id,
                    "party_type": "broker",
                    "full_name": broker["full_name"],
                    "email": broker.get("email"),
                    "phone": None,
                    "date_of_birth": None,
                },
            )
        conn.execute(
            INSERT_QUOTE,
            {
                "quote_id": quote_id,
                "lob": lob,
                "customer_id": customer_id,
                "broker_id": broker_id,
                "premium_amount": premium,
                "currency": "USD",
                "correlation_id": envelope["correlation_id"],
                "requested_at": payload["requested_at"],
                "priced_at": now,
            },
        )
        conn.execute(INSERT_DETAIL[lob], {"quote_id": quote_id, **detail})
        log_event(conn, envelope, topic, partition, offset, schema_id, CONSUMER_NAME)

    priced_payload = {
        "quote_id": quote_id,
        "premium_amount": premium,
        "currency": "USD",
        "pricing_factors": pricing_factors,
        "lob_detail": detail,
        "status": "priced",
        "priced_at": now,
    }
    priced_envelope = new_envelope(lob, "quote-priced", CONSUMER_NAME, envelope["correlation_id"], priced_payload)
    producer.publish(lob, "quote-priced", priced_envelope, key=quote_id)
    print(f"[pricing-engine] {lob} quote {quote_id} priced at {premium}")


def main():
    topics = [topic_name(lob, "quote-requested") for lob in LOBS]
    consumer = make_consumer(topics, group_id="pricing-engine")
    deserializer = make_deserializer()
    producer = EventProducer()
    print(f"[pricing-engine] listening on {topics}")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print("[pricing-engine] consumer error:", msg.error())
                continue
            schema_id = schema_id_of(msg.value())
            try:
                envelope = deserializer(msg.value(), None)
            except Exception as e:  # noqa: BLE001 - invalid/unparseable message -> DLQ, keep consuming
                print(f"[pricing-engine] schema validation failed, routing to DLQ: {e}")
                producer.publish_dlq(msg.topic(), msg.value(), str(e))
                producer.flush()
                continue
            try:
                handle(envelope, producer, msg.topic(), msg.partition(), msg.offset(), schema_id)
                producer.flush()
            except Exception as e:  # noqa: BLE001 - demo worker: route to DLQ, keep consuming
                print(f"[pricing-engine] FAILED to process {envelope.get('event_id')}: {e}")
                producer.publish_dlq(msg.topic(), msg.value(), str(e), key=envelope.get("event_id"))
                producer.flush()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
