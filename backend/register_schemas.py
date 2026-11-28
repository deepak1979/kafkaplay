"""Registers every generated JSON Schema with Apicurio Registry via its Confluent-
compatible API, one subject per topic ("<topic>-value"), so confluent-kafka's
standard JSONSerializer/JSONDeserializer (schema_registry.json_schema) can be used
unmodified against Apicurio for schema-ID-tagged produce/consume.
"""
import json
import os

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

from common.domain import LOBS, EVENT_TYPES, topic_name

SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8080/apis/ccompat/v7")
SCHEMAS_DIR = os.path.join(os.path.dirname(__file__), "..", "schemas")

client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})


def main():
    for lob in LOBS:
        for event_type in EVENT_TYPES:
            topic = topic_name(lob, event_type)
            subject = f"{topic}-value"
            fname = f"{topic}.json"
            path = os.path.join(SCHEMAS_DIR, fname)
            with open(path, "r", encoding="utf-8") as f:
                schema_str = f.read()
            schema = Schema(schema_str, schema_type="JSON")
            schema_id = client.register_schema(subject, schema)
            print(f"{subject} -> schema_id={schema_id}")


if __name__ == "__main__":
    main()
