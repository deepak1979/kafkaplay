import json
import os

from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

engine = create_engine(os.environ["DATABASE_URL"], pool_pre_ping=True)

_entity_engines: dict[str, object] = {}


def entity_engine(entity_code: str):
    """Lazily-created engine for one entity's own database (Kafkaplay_Entity_<CODE>)."""
    if entity_code not in _entity_engines:
        env_key = f"ENTITY_{entity_code.upper()}_DATABASE_URL"
        _entity_engines[entity_code] = create_engine(os.environ[env_key], pool_pre_ping=True)
    return _entity_engines[entity_code]

LOG_EVENT_SQL = text(
    """
    INSERT INTO kafka_event_log
        (event_id, event_type, event_version, lob, correlation_id, topic,
         kafka_partition, kafka_offset, schema_id, source_system, consumer_name,
         occurred_at, payload)
    VALUES
        (:event_id, :event_type, :event_version, :lob, :correlation_id, :topic,
         :kafka_partition, :kafka_offset, :schema_id, :source_system, :consumer_name,
         :occurred_at, :payload)
    """
)


def log_event(conn, envelope: dict, topic: str, partition: int, offset: int, schema_id: int, consumer_name: str):
    conn.execute(
        LOG_EVENT_SQL,
        {
            "event_id": envelope["event_id"],
            "event_type": envelope["event_type"],
            "event_version": envelope["event_version"],
            "lob": envelope["lob"],
            "correlation_id": envelope["correlation_id"],
            "topic": topic,
            "kafka_partition": partition,
            "kafka_offset": offset,
            "schema_id": schema_id,
            "source_system": envelope["source_system"],
            "consumer_name": consumer_name,
            "occurred_at": envelope["occurred_at"],
            "payload": json.dumps(envelope),
        },
    )
