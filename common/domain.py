"""Validation and normalization for warehouse domain events."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

EVENT_TYPES = {
    "PRODUCT_RECEIVED",
    "PRODUCT_SHIPPED",
    "PRODUCT_MOVED",
    "PRODUCT_RESERVED",
    "PRODUCT_RELEASED",
    "INVENTORY_COUNTED",
    "ORDER_CREATED",
    "ORDER_COMPLETED",
}

PRODUCT_ZONE_EVENTS = {
    "PRODUCT_RECEIVED",
    "PRODUCT_SHIPPED",
    "PRODUCT_RESERVED",
    "PRODUCT_RELEASED",
    "INVENTORY_COUNTED",
}
QUANTITY_EVENTS = {
    "PRODUCT_RECEIVED",
    "PRODUCT_SHIPPED",
    "PRODUCT_MOVED",
    "PRODUCT_RESERVED",
    "PRODUCT_RELEASED",
}


class EventValidationError(ValueError):
    """The event is structurally invalid or violates a domain invariant."""


def parse_event_timestamp(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise EventValidationError(f"Invalid event_timestamp: {value!r}") from exc
    else:
        raise EventValidationError("event_timestamp must be an ISO-8601 string")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _required_text(event: dict[str, Any], field: str) -> str:
    value = event.get(field)
    if not isinstance(value, str) or not value.strip():
        raise EventValidationError(f"{field} must be a non-empty string")
    return value.strip()


def _positive_integer(event: dict[str, Any], field: str) -> int:
    value = event.get(field)
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise EventValidationError(f"Invalid {field}: {value!r} (must be a positive integer)")
    return value


def normalize_event(event: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(event, dict):
        raise EventValidationError("Event payload must be a JSON object")

    normalized = dict(event)
    _required_text(normalized, "event_id")
    event_type = _required_text(normalized, "event_type").upper()
    if event_type not in EVENT_TYPES:
        raise EventValidationError(f"Unsupported event_type: {event_type}")
    normalized["event_type"] = event_type
    normalized["event_timestamp"] = parse_event_timestamp(normalized.get("event_timestamp"))
    normalized["version"] = int(normalized.get("version") or 1)

    if event_type in PRODUCT_ZONE_EVENTS:
        _required_text(normalized, "product_id")
        _required_text(normalized, "zone_id")
    elif event_type == "PRODUCT_MOVED":
        _required_text(normalized, "product_id")
        from_zone = _required_text(normalized, "from_zone_id")
        to_zone = _required_text(normalized, "to_zone_id")
        if from_zone == to_zone:
            raise EventValidationError("from_zone_id and to_zone_id must be different")
    elif event_type in {"ORDER_CREATED", "ORDER_COMPLETED"}:
        _required_text(normalized, "order_id")

    if event_type in QUANTITY_EVENTS:
        normalized["quantity"] = _positive_integer(normalized, "quantity")

    if event_type == "INVENTORY_COUNTED":
        count = normalized.get("counted_quantity")
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise EventValidationError(
                f"Invalid counted_quantity: {count!r} (must be a non-negative integer)"
            )

    if event_type == "ORDER_CREATED":
        items = normalized.get("items")
        if not isinstance(items, list) or not items:
            raise EventValidationError("ORDER_CREATED must contain a non-empty items array")
        merged_items: dict[tuple[str, str], int] = {}
        for index, item in enumerate(items):
            if not isinstance(item, dict):
                raise EventValidationError(f"items[{index}] must be an object")
            product_id = _required_text(item, "product_id")
            zone_id = _required_text(item, "zone_id")
            quantity = _positive_integer(item, "quantity")
            key = (product_id, zone_id)
            merged_items[key] = merged_items.get(key, 0) + quantity
        normalized["items"] = [
            {"product_id": product_id, "zone_id": zone_id, "quantity": quantity}
            for (product_id, zone_id), quantity in merged_items.items()
        ]

    if event_type == "ORDER_COMPLETED":
        normalized["items"] = []

    if normalized.get("supplier_id") is not None:
        if not isinstance(normalized["supplier_id"], str) or not normalized["supplier_id"].strip():
            raise EventValidationError("supplier_id must be null or a non-empty string")
        normalized["supplier_id"] = normalized["supplier_id"].strip()

    return normalized
