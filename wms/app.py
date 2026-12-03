"""HTTP WMS producer API. It validates transport fields and publishes Avro events."""

from __future__ import annotations

import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from confluent_kafka import Producer
from fastapi import FastAPI, HTTPException, Query

from common.schema import SchemaRegistryClient

app = FastAPI(
    title="Smart Warehouse WMS Producer",
    version="1.0.0",
    description="Publishes versioned Avro warehouse events to Kafka.",
)

TOPIC = os.getenv("KAFKA_TOPIC", "warehouse-events")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
producer: Producer | None = None
registry: SchemaRegistryClient | None = None


@app.on_event("startup")
def startup() -> None:
    global producer, registry
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "client.id": "wms-producer",
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 15000,
        }
    )
    registry = SchemaRegistryClient()


@app.on_event("shutdown")
def shutdown() -> None:
    if producer is not None:
        producer.flush(10)


def _partition_key(event: dict[str, Any]) -> str:
    if event.get("product_id"):
        return str(event["product_id"])
    if event.get("items"):
        # Single-product order events stay in that product's partition when possible.
        product_ids = {str(item.get("product_id")) for item in event["items"] if item.get("product_id")}
        if len(product_ids) == 1:
            return next(iter(product_ids))
    if event.get("order_id"):
        return str(event["order_id"])
    return str(event["event_id"])


def _publish(event: dict[str, Any], schema_version: str) -> dict[str, Any]:
    if producer is None or registry is None:
        raise HTTPException(status_code=503, detail="WMS producer is not initialized")
    if schema_version not in {"v1", "v2"}:
        raise HTTPException(status_code=400, detail="schema_version must be v1 or v2")

    normalized = dict(event)
    normalized.setdefault("event_id", str(uuid.uuid4()))
    normalized.setdefault("event_timestamp", datetime.now(timezone.utc).isoformat())
    normalized["version"] = 1 if schema_version == "v1" else 2
    try:
        payload = registry.encode(normalized, schema_version)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Schema Registry/Avro error: {exc}") from exc

    delivery: list[Exception | None] = []

    def on_delivery(error: Exception | None, _message: Any) -> None:
        delivery.append(error)

    try:
        producer.produce(
            TOPIC,
            key=_partition_key(normalized).encode("utf-8"),
            value=payload,
            callback=on_delivery,
        )
        remaining = producer.flush(15)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Kafka publish failed: {exc}") from exc

    if remaining != 0 or not delivery or delivery[0] is not None:
        raise HTTPException(status_code=503, detail="Kafka did not acknowledge the event")

    return {
        "status": "published",
        "topic": TOPIC,
        "event_id": normalized["event_id"],
        "event_type": normalized.get("event_type"),
        "schema_version": schema_version.upper(),
        "key": _partition_key(normalized),
    }


@app.get("/health")
def health() -> dict[str, str]:
    if producer is None or registry is None:
        raise HTTPException(status_code=503, detail="not initialized")
    try:
        producer.list_topics(timeout=3)
        return {"status": "ok"}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Kafka unavailable: {exc}") from exc


@app.get("/")
def root() -> dict[str, str]:
    return {
        "service": "smart-warehouse-wms",
        "docs": "/docs",
        "events_topic": TOPIC,
    }


@app.post("/events")
def publish_event(
    event: dict[str, Any],
    schema_version: str = Query(default="v1", pattern="^v[12]$"),
) -> dict[str, Any]:
    """Publish one event. The consumer performs full domain validation."""
    return _publish(event, schema_version.lower())


@app.post("/demo")
def publish_demo() -> dict[str, Any]:
    """Publish a sequential end-to-end stock/order demo for a fresh SKU."""
    sku = f"DEMO-{uuid.uuid4().hex[:8].upper()}"
    zone_a = "ZONE-A"
    zone_b = "ZONE-B"
    order_id = f"ORDER-{uuid.uuid4().hex[:8].upper()}"
    now = datetime.now(timezone.utc)
    events = [
        {
            "event_type": "PRODUCT_RECEIVED",
            "product_id": sku,
            "zone_id": zone_a,
            "quantity": 100,
            "supplier_id": "SUP-DEMO-001",
        },
        {
            "event_type": "PRODUCT_RESERVED",
            "product_id": sku,
            "zone_id": zone_a,
            "quantity": 30,
        },
        {
            "event_type": "PRODUCT_MOVED",
            "product_id": sku,
            "from_zone_id": zone_a,
            "to_zone_id": zone_b,
            "quantity": 20,
        },
        {
            "event_type": "PRODUCT_SHIPPED",
            "product_id": sku,
            "zone_id": zone_a,
            "quantity": 10,
        },
        {
            "event_type": "ORDER_CREATED",
            "order_id": order_id,
            "items": [{"product_id": sku, "zone_id": zone_a, "quantity": 15}],
        },
        {
            "event_type": "ORDER_COMPLETED",
            "order_id": order_id,
            # Keep the completion event in the same Kafka partition as this one-product order.
            "product_id": sku,
        },
    ]
    published = []
    for index, event in enumerate(events):
        # Strictly increasing timestamps ensure the sequence-number-independent ordering rule.
        event["event_timestamp"] = (now + timedelta(milliseconds=index + 1)).isoformat()
        published.append(_publish(event, "v2" if index == 0 else "v1"))
        time.sleep(0.03)
    return {"status": "published", "product_id": sku, "order_id": order_id, "events": published}
