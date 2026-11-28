"""Schema-registry-aware Kafka producer/consumer helpers, shared by all three
services (front-office, pricing-engine, policy-engine). Every message is written
with the Confluent wire format (magic byte + 4-byte schema id + JSON body) via
Apicurio's Confluent-compatible API, and read back the same way - the embedded
schema id is what makes each message self-describing and governed.
"""
import json
import os
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONDeserializer, JSONSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from .domain import CLASSIFICATION, topic_name

SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8080/apis/ccompat/v7")
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMAS_DIR = os.path.join(os.path.dirname(__file__), "..", "..", "schemas")

_registry_client = None


def registry_client() -> SchemaRegistryClient:
    global _registry_client
    if _registry_client is None:
        _registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    return _registry_client


def _schema_str(lob: str, event_type: str) -> str:
    path = os.path.join(SCHEMAS_DIR, f"{topic_name(lob, event_type)}.json")
    with open(path, "r", encoding="utf-8") as f:
        return f.read()


def new_envelope(lob: str, event_type: str, source_system: str, correlation_id: str, payload: dict) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_version": 1,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "source_system": source_system,
        "lob": lob,
        "correlation_id": correlation_id,
        # Embedded directly so any consumer (or governance tooling) can read it off
        # the message with zero extra lookups - no registry/catalog call needed just
        # to know whether a message carries PII. Deterministic per event_type, see
        # common/domain.py CLASSIFICATION.
        "data_classification": CLASSIFICATION[event_type],
        "payload": payload,
    }


class EventProducer:
    """One Producer, with a lazily-built JSONSerializer per (lob, event_type)."""

    def __init__(self):
        self._producer = Producer({"bootstrap.servers": BOOTSTRAP})
        self._serializers: dict[tuple[str, str], JSONSerializer] = {}

    def _serializer_for(self, lob: str, event_type: str) -> JSONSerializer:
        key = (lob, event_type)
        if key not in self._serializers:
            self._serializers[key] = JSONSerializer(
                _schema_str(lob, event_type), registry_client(), to_dict=lambda obj, ctx: obj
            )
        return self._serializers[key]

    def publish(self, lob: str, event_type: str, envelope: dict, key: str):
        topic = topic_name(lob, event_type)
        serializer = self._serializer_for(lob, event_type)
        value = serializer(envelope, SerializationContext(topic, MessageField.VALUE))
        self._producer.produce(topic, key=key.encode("utf-8"), value=value, callback=_on_delivery)
        self._producer.poll(0)

    def publish_dlq(self, topic: str, raw_value: bytes | None, error: str, key: str | None = None):
        """Routes a message that failed schema validation or processing to its
        topic's dead-letter queue, raw (no schema enforced on the DLQ itself)."""
        import base64

        dlq_topic = f"{topic}.dlq"
        body = json.dumps(
            {
                "error": error,
                "original_topic": topic,
                "failed_at": datetime.now(timezone.utc).isoformat(),
                "raw_base64": base64.b64encode(raw_value).decode("ascii") if raw_value else None,
            }
        ).encode("utf-8")
        self._producer.produce(dlq_topic, key=(key.encode("utf-8") if key else None), value=body, callback=_on_delivery)
        self._producer.poll(0)

    def flush(self):
        self._producer.flush()


def _on_delivery(err, msg):
    if err is not None:
        print("Delivery failed:", err)


def schema_id_of(raw_value: bytes) -> int | None:
    """Extract the 4-byte schema id from the Confluent wire-format header, for audit logging."""
    import struct

    if raw_value is None or len(raw_value) <= 5:
        return None
    _magic, schema_id = struct.unpack(">bI", raw_value[:5])
    return schema_id


def make_consumer(topics: list[str], group_id: str, auto_offset_reset: str = "earliest") -> Consumer:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": group_id,
            "auto.offset.reset": auto_offset_reset,
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe(topics)
    return consumer


def make_deserializer() -> JSONDeserializer:
    # schema_str=None -> resolves+validates against the schema id embedded in each
    # message, so one deserializer works across every topic/LOB/event type.
    return JSONDeserializer(None, from_dict=lambda d, ctx: d, schema_registry_client=registry_client())
