from __future__ import annotations

import json
import os
from typing import Any, Callable

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField


def make_feature_deserializer() -> Callable[[bytes, str], Any]:
    """
    (value_bytes, topic) -> python dict/object

    Supports:
      - json-registry (SR framing + JSON payload)
      - avro (SR framing + avro payload)
      - plain JSON (utf-8)
    """
    sr_url = os.getenv("SCHEMA_REGISTRY_URL", "").strip()
    if not sr_url:
        return lambda b, _topic: json.loads(b.decode("utf-8"))

    conf = {"url": sr_url}
    sr_key = os.getenv("SCHEMA_REGISTRY_API_KEY", "").strip()
    sr_secret = os.getenv("SCHEMA_REGISTRY_API_SECRET", "").strip()
    if sr_key and sr_secret:
        conf["basic.auth.user.info"] = f"{sr_key}:{sr_secret}"

    client = SchemaRegistryClient(conf)
    avro_deser = AvroDeserializer(client)

    def _deser(b: bytes, topic: str):
        # Confluent Schema Registry framing: [magic=0][schema_id(4 bytes)][payload...]
        if b and len(b) >= 5 and b[0] == 0:
            # Try json-registry first (payload is JSON text)
            try:
                return json.loads(b[5:].decode("utf-8"))
            except Exception:
                pass

        # Try Avro (will work if payload is Avro)
        try:
            return avro_deser(b, SerializationContext(topic, MessageField.VALUE))
        except Exception:
            # Fallback: plain JSON
            return json.loads(b.decode("utf-8"))

    return _deser
