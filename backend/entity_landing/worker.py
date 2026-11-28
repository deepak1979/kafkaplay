"""Entity Landing - one process per legal entity (UK/DE/BE), each subscribed only
to its own LOB's 5 topics (per common.domain.ENTITY_LOB), landing every event
untouched into that entity's own database's raw_events table.

This is step 1 of the entity data/analytics track: raw layer only. No cleansing or
modeling here - just a faithful, append-only copy of what came off the governed
topics, scoped per entity. Later steps (silver/gold, cross-entity reporting, etc.)
build on top of this once the raw layer is proven out.

Usage: python -m entity_landing.worker <uk|de|be>
"""
import json
import sys

from sqlalchemy import text

from common.db import entity_engine
from common.domain import ENTITY_LOB, ENTITY_NAMES, EVENT_TYPES, topic_name
from common.kafka_io import make_consumer, make_deserializer, schema_id_of

INSERT_RAW_EVENT = text(
    """
    INSERT INTO raw_events
        (event_id, event_type, event_version, entity_code, lob, correlation_id, topic,
         kafka_partition, kafka_offset, schema_id, source_system, occurred_at, raw_payload)
    VALUES
        (:event_id, :event_type, :event_version, :entity_code, :lob, :correlation_id, :topic,
         :kafka_partition, :kafka_offset, :schema_id, :source_system, :occurred_at, :raw_payload)
    """
)


def land(envelope: dict, entity_code: str, topic: str, partition: int, offset: int, schema_id, engine):
    with engine.begin() as conn:
        exists = conn.execute(
            text("SELECT 1 FROM raw_events WHERE event_id = :id"), {"id": envelope["event_id"]}
        ).first()
        if exists:
            return
        conn.execute(
            INSERT_RAW_EVENT,
            {
                "event_id": envelope["event_id"],
                "event_type": envelope["event_type"],
                "event_version": envelope["event_version"],
                "entity_code": entity_code,
                "lob": envelope["lob"],
                "correlation_id": envelope["correlation_id"],
                "topic": topic,
                "kafka_partition": partition,
                "kafka_offset": offset,
                "schema_id": schema_id,
                "source_system": envelope["source_system"],
                "occurred_at": envelope["occurred_at"],
                "raw_payload": json.dumps(envelope),
            },
        )


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in ENTITY_LOB:
        print(f"Usage: python -m entity_landing.worker <{'|'.join(ENTITY_LOB.keys())}>")
        sys.exit(1)

    entity_code = sys.argv[1]
    lob = ENTITY_LOB[entity_code]
    entity_name = ENTITY_NAMES[entity_code]
    engine = entity_engine(entity_code)

    topics = [topic_name(lob, event_type) for event_type in EVENT_TYPES]
    # "earliest": the raw layer's job is to be a faithful full copy of everything that's
    # ever happened on this entity's LOB, same reasoning as datamart_loader - landing is
    # idempotent (event_id existence check above), so a full replay on first run is safe
    # and exactly what we want for a backfilled raw layer.
    consumer = make_consumer(topics, group_id=f"entity-{entity_code}-landing")
    deserializer = make_deserializer()
    print(f"[entity-{entity_code}] {entity_name} (LOB={lob}) listening on {topics}")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[entity-{entity_code}] consumer error:", msg.error())
                continue
            schema_id = schema_id_of(msg.value())
            try:
                envelope = deserializer(msg.value(), None)
            except Exception as e:  # noqa: BLE001 - demo loader: log and keep consuming
                print(f"[entity-{entity_code}] skipping unparseable message: {e}")
                continue
            try:
                land(envelope, entity_code, msg.topic(), msg.partition(), msg.offset(), schema_id, engine)
            except Exception as e:  # noqa: BLE001 - demo loader: log and keep consuming
                print(f"[entity-{entity_code}] FAILED to land {envelope.get('event_id')}: {e}")
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
