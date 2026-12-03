"""Confluent Schema Registry + Avro helpers for warehouse events."""

from __future__ import annotations

import copy
import io
import json
import os
import time
from typing import Any

import requests
from fastavro import parse_schema, schemaless_reader, schemaless_writer

SCHEMA_SUBJECT = "warehouse-event-value"
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")

_ITEM_SCHEMA = {
    "type": "record",
    "name": "OrderItem",
    "fields": [
        {"name": "product_id", "type": "string"},
        {"name": "zone_id", "type": "string"},
        {"name": "quantity", "type": "long"},
    ],
}

_BASE_FIELDS = [
    {"name": "event_id", "type": "string"},
    {"name": "event_type", "type": "string"},
    {"name": "event_timestamp", "type": "string"},
    {"name": "product_id", "type": ["null", "string"], "default": None},
    {"name": "zone_id", "type": ["null", "string"], "default": None},
    {"name": "from_zone_id", "type": ["null", "string"], "default": None},
    {"name": "to_zone_id", "type": ["null", "string"], "default": None},
    {"name": "quantity", "type": ["null", "long"], "default": None},
    {"name": "counted_quantity", "type": ["null", "long"], "default": None},
    {"name": "order_id", "type": ["null", "string"], "default": None},
    {"name": "items", "type": {"type": "array", "items": _ITEM_SCHEMA}, "default": []},
    {"name": "version", "type": "int", "default": 1},
]

SCHEMA_V1: dict[str, Any] = {
    "type": "record",
    "name": "WarehouseEvent",
    "namespace": "com.example.smartwarehouse",
    "fields": list(_BASE_FIELDS),
}

SCHEMA_V2: dict[str, Any] = {
    "type": "record",
    "name": "WarehouseEvent",
    "namespace": "com.example.smartwarehouse",
    "fields": list(_BASE_FIELDS)
    + [{"name": "supplier_id", "type": ["null", "string"], "default": None}],
}

PARSED_SCHEMAS = {
    "v1": parse_schema(copy.deepcopy(SCHEMA_V1)),
    "v2": parse_schema(copy.deepcopy(SCHEMA_V2)),
}


class SchemaRegistryError(RuntimeError):
    """Raised when Schema Registry cannot provide a schema."""


class SchemaRegistryClient:
    def __init__(self, base_url: str | None = None, timeout: float = 5.0):
        self.base_url = (base_url or SCHEMA_REGISTRY_URL).rstrip("/")
        self.timeout = timeout
        self.session = requests.Session()
        self._schema_cache: dict[int, dict[str, Any]] = {}
        self._schema_id_cache: dict[str, int] = {}

    def _request(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        url = f"{self.base_url}{path}"
        last_error: Exception | None = None
        for attempt in range(10):
            try:
                response = self.session.request(method, url, timeout=self.timeout, **kwargs)
                response.raise_for_status()
                return response
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                if attempt == 9:
                    break
                time.sleep(min(0.5 * (attempt + 1), 3.0))
        raise SchemaRegistryError(f"Schema Registry request failed: {method} {url}: {last_error}")

    def register_schema(self, version: str) -> int:
        version = version.lower()
        if version not in PARSED_SCHEMAS:
            raise ValueError("schema_version must be 'v1' or 'v2'")
        if version in self._schema_id_cache:
            return self._schema_id_cache[version]
        schema = SCHEMA_V1 if version == "v1" else SCHEMA_V2
        response = self._request(
            "POST",
            f"/subjects/{SCHEMA_SUBJECT}/versions",
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
            json={"schemaType": "AVRO", "schema": json.dumps(schema, separators=(",", ":"))},
        )
        schema_id = int(response.json()["id"])
        self._schema_id_cache[version] = schema_id
        self._schema_cache[schema_id] = schema
        return schema_id

    def get_schema(self, schema_id: int) -> dict[str, Any]:
        if schema_id not in self._schema_cache:
            response = self._request("GET", f"/schemas/ids/{schema_id}")
            self._schema_cache[schema_id] = json.loads(response.json()["schema"])
        return self._schema_cache[schema_id]

    def encode(self, event: dict[str, Any], version: str = "v1") -> bytes:
        schema_id = self.register_schema(version)
        schema = PARSED_SCHEMAS[version.lower()]
        field_names = {field["name"] for field in schema["fields"]}
        record = {key: value for key, value in event.items() if key in field_names}
        output = io.BytesIO()
        schemaless_writer(output, schema, record)
        return b"\x00" + schema_id.to_bytes(4, byteorder="big") + output.getvalue()

    def decode(self, payload: bytes) -> tuple[dict[str, Any], int]:
        if len(payload) < 5 or payload[0] != 0:
            raise SchemaRegistryError("Message does not use Confluent Avro wire format")
        schema_id = int.from_bytes(payload[1:5], byteorder="big")
        schema = self.get_schema(schema_id)
        parsed_schema = parse_schema(copy.deepcopy(schema))
        event = schemaless_reader(io.BytesIO(payload[5:]), parsed_schema)
        version = 2 if any(field["name"] == "supplier_id" for field in schema["fields"]) else 1
        # V1 has no supplier_id field; normalize the application representation.
        event.setdefault("supplier_id", None)
        return event, version
