"""Cassandra persistence layer for the warehouse state projection."""

from __future__ import annotations

import os
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, EXEC_PROFILE_DEFAULT, ExecutionProfile
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import BatchStatement, BatchType

from common.domain import EventValidationError


class InvalidStateTransition(EventValidationError):
    """An event is valid structurally but cannot be applied to current stock."""


class CassandraStore:
    def __init__(self) -> None:
        contact_points = [
            value.strip()
            for value in os.getenv(
                "CASSANDRA_CONTACT_POINTS", "cassandra-1,cassandra-2,cassandra-3"
            ).split(",")
            if value.strip()
        ]
        local_dc = os.getenv("CASSANDRA_LOCAL_DC", "datacenter1")
        read_name = os.getenv("CASSANDRA_READ_CONSISTENCY", "QUORUM").upper()
        write_name = os.getenv("CASSANDRA_WRITE_CONSISTENCY", "QUORUM").upper()
        if read_name not in {"ONE", "QUORUM"}:
            raise ValueError("CASSANDRA_READ_CONSISTENCY must be ONE or QUORUM")
        if write_name != "QUORUM":
            raise ValueError("This project uses QUORUM for all Cassandra writes")
        self.write_consistency = ConsistencyLevel.QUORUM

        profile = ExecutionProfile(
            consistency_level=getattr(ConsistencyLevel, read_name),
            load_balancing_policy=TokenAwarePolicy(
                DCAwareRoundRobinPolicy(local_dc=local_dc)
            ),
        )
        self.cluster = Cluster(
            contact_points=contact_points,
            port=int(os.getenv("CASSANDRA_PORT", "9042")),
            execution_profiles={EXEC_PROFILE_DEFAULT: profile},
            protocol_version=4,
        )

        last_error: Exception | None = None
        deadline = time.monotonic() + int(os.getenv("CASSANDRA_CONNECT_TIMEOUT", "180"))
        while time.monotonic() < deadline:
            try:
                self.session = self.cluster.connect("warehouse")
                self._prepare_statements()
                return
            except Exception as exc:  # Cassandra nodes may still be joining the ring.
                last_error = exc
                time.sleep(3)
        self.cluster.shutdown()
        raise RuntimeError(f"Could not connect to Cassandra: {last_error}")

    def _prepare_statements(self) -> None:
        cql = {
            "processed": "INSERT INTO processed_events (event_id, processed_at, result) VALUES (%s, %s, %s)",
            "product_zone": "INSERT INTO inventory_by_product_zone (product_id, zone_id, available_quantity, reserved_quantity, supplier_id, last_event_timestamp) VALUES (%s, %s, %s, %s, %s, %s)",
            "product": "INSERT INTO inventory_by_product (product_id, total_available, total_reserved, last_event_timestamp) VALUES (%s, %s, %s, %s)",
            "zone": "INSERT INTO inventory_by_zone (zone_id, product_id, available_quantity, reserved_quantity, last_event_timestamp) VALUES (%s, %s, %s, %s, %s, %s)",
            "history": "INSERT INTO event_history (product_id, event_timestamp, event_id, event_type, zone_id, quantity, processing_result) VALUES (%s, %s, %s, %s, %s, %s, %s)",
            "order": "INSERT INTO orders_by_id (order_id, status, created_at) VALUES (%s, %s, %s)",
            "order_item": "INSERT INTO order_items_by_id (order_id, product_id, zone_id, quantity) VALUES (%s, %s, %s, %s)",
            "order_status": "UPDATE orders_by_id SET status = %s WHERE order_id = %s",
        }
        self.statements = {name: self.session.prepare(statement) for name, statement in cql.items()}

    def health_check(self) -> bool:
        try:
            self.session.execute("SELECT release_version FROM system.local", timeout=3)
            return True
        except Exception:
            return False

    def is_processed(self, event_id: str) -> bool:
        row = self.session.execute(
            "SELECT event_id FROM processed_events WHERE event_id = %s", (event_id,)
        ).one()
        return row is not None

    def _product_state(self, product_id: str) -> Any:
        return self.session.execute(
            "SELECT total_available, total_reserved, last_event_timestamp "
            "FROM inventory_by_product WHERE product_id = %s",
            (product_id,),
        ).one()

    def _zone_state(self, product_id: str, zone_id: str) -> Any:
        return self.session.execute(
            "SELECT available_quantity, reserved_quantity, supplier_id "
            "FROM inventory_by_product_zone WHERE product_id = %s AND zone_id = %s",
            (product_id, zone_id),
        ).one()

    def _order_state(self, order_id: str) -> Any:
        return self.session.execute(
            "SELECT status FROM orders_by_id WHERE order_id = %s", (order_id,)
        ).one()

    def _order_items(self, order_id: str) -> list[Any]:
        return list(
            self.session.execute(
                "SELECT product_id, zone_id, quantity FROM order_items_by_id WHERE order_id = %s",
                (order_id,),
            )
        )

    @staticmethod
    def _as_utc(value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    def _add_change(
        self,
        changes: dict[tuple[str, str], dict[str, Any]],
        product_id: str,
        zone_id: str,
        available_delta: int = 0,
        reserved_delta: int = 0,
        available_set: int | None = None,
        supplier_id: str | None = None,
        set_supplier: bool = False,
    ) -> None:
        key = (product_id, zone_id)
        change = changes.setdefault(
            key,
            {
                "available_delta": 0,
                "reserved_delta": 0,
                "available_set": None,
                "supplier_id": None,
                "set_supplier": False,
            },
        )
        change["available_delta"] += available_delta
        change["reserved_delta"] += reserved_delta
        if available_set is not None:
            change["available_set"] = available_set
        if set_supplier:
            change["supplier_id"] = supplier_id
            change["set_supplier"] = True

    def _build_changes(
        self, event: dict[str, Any]
    ) -> tuple[dict[tuple[str, str], dict[str, Any]], list[dict[str, Any]], str | None]:
        event_type = event["event_type"]
        changes: dict[tuple[str, str], dict[str, Any]] = {}
        order_items: list[dict[str, Any]] = []
        order_status: str | None = None
        quantity = event.get("quantity")

        if event_type == "PRODUCT_RECEIVED":
            self._add_change(
                changes,
                event["product_id"],
                event["zone_id"],
                available_delta=quantity,
                supplier_id=event.get("supplier_id"),
                set_supplier=True,
            )
        elif event_type == "PRODUCT_SHIPPED":
            self._add_change(changes, event["product_id"], event["zone_id"], available_delta=-quantity)
        elif event_type == "PRODUCT_MOVED":
            self._add_change(
                changes, event["product_id"], event["from_zone_id"], available_delta=-quantity
            )
            self._add_change(
                changes, event["product_id"], event["to_zone_id"], available_delta=quantity
            )
        elif event_type == "PRODUCT_RESERVED":
            self._add_change(
                changes,
                event["product_id"],
                event["zone_id"],
                available_delta=-quantity,
                reserved_delta=quantity,
            )
        elif event_type == "PRODUCT_RELEASED":
            self._add_change(
                changes,
                event["product_id"],
                event["zone_id"],
                available_delta=quantity,
                reserved_delta=-quantity,
            )
        elif event_type == "INVENTORY_COUNTED":
            self._add_change(
                changes,
                event["product_id"],
                event["zone_id"],
                available_set=event["counted_quantity"],
            )
        elif event_type == "ORDER_CREATED":
            order_status = "CREATED"
            order_items = list(event["items"])
            for item in order_items:
                self._add_change(
                    changes,
                    item["product_id"],
                    item["zone_id"],
                    available_delta=-item["quantity"],
                    reserved_delta=item["quantity"],
                )
        elif event_type == "ORDER_COMPLETED":
            order_status = "COMPLETED"
            order_items = [
                {
                    "product_id": row.product_id,
                    "zone_id": row.zone_id,
                    "quantity": row.quantity,
                }
                for row in self._order_items(event["order_id"])
            ]
            if not order_items:
                raise InvalidStateTransition(
                    f"Cannot complete order {event['order_id']}: order does not exist or has no items"
                )
            for item in order_items:
                self._add_change(
                    changes,
                    item["product_id"],
                    item["zone_id"],
                    reserved_delta=-item["quantity"],
                )
        return changes, order_items, order_status

    def _mark_only(self, event: dict[str, Any], result: str, products: set[str]) -> None:
        batch = BatchStatement(
            batch_type=BatchType.LOGGED, consistency_level=self.write_consistency
        )
        now = datetime.now(timezone.utc)
        batch.add(self.statements["processed"], (event["event_id"], now, result))
        for product_id in products:
            batch.add(
                self.statements["history"],
                (
                    product_id,
                    event["event_timestamp"],
                    event["event_id"],
                    event["event_type"],
                    event.get("zone_id") or event.get("from_zone_id"),
                    event.get("quantity") or event.get("counted_quantity"),
                    result,
                ),
            )
        self.session.execute(batch)

    def apply_event(self, event: dict[str, Any]) -> str:
        """Apply an already validated event in one logged Cassandra batch."""
        event_id = event["event_id"]
        if self.is_processed(event_id):
            return "duplicate"

        event_type = event["event_type"]
        order_id = event.get("order_id")
        if event_type == "ORDER_CREATED":
            existing_order = self._order_state(order_id)
            if existing_order is not None:
                self._mark_only(event, "duplicate_order", set())
                return "duplicate_order"
        elif event_type == "ORDER_COMPLETED":
            existing_order = self._order_state(order_id)
            if existing_order is None:
                raise InvalidStateTransition(f"Order {order_id} does not exist")
            if existing_order.status == "COMPLETED":
                self._mark_only(event, "already_completed", set())
                return "already_completed"
            if existing_order.status != "CREATED":
                raise InvalidStateTransition(
                    f"Order {order_id} has invalid status {existing_order.status}"
                )

        changes, order_items, order_status = self._build_changes(event)
        products = {product_id for product_id, _ in changes}
        event_timestamp = event["event_timestamp"]

        product_rows: dict[str, Any] = {}
        stale_products: set[str] = set()
        for product_id in products:
            row = self._product_state(product_id)
            product_rows[product_id] = row
            last_timestamp = self._as_utc(row.last_event_timestamp) if row else None
            if last_timestamp is not None and event_timestamp <= last_timestamp:
                stale_products.add(product_id)

        # Multi-product order operations are all-or-nothing at the projection level.
        if stale_products:
            self._mark_only(event, "ignored_stale", products)
            return "ignored_stale"

        batch = BatchStatement(
            batch_type=BatchType.LOGGED, consistency_level=self.write_consistency
        )
        aggregate_deltas: dict[str, list[int]] = defaultdict(lambda: [0, 0])

        for (product_id, zone_id), change in changes.items():
            current = self._zone_state(product_id, zone_id)
            old_available = int(current.available_quantity) if current else 0
            old_reserved = int(current.reserved_quantity) if current else 0
            old_supplier = current.supplier_id if current else None

            if change["available_set"] is None:
                new_available = old_available + int(change["available_delta"])
            else:
                new_available = int(change["available_set"]) + int(change["available_delta"])
            new_reserved = old_reserved + int(change["reserved_delta"])

            if new_available < 0:
                raise InvalidStateTransition(
                    f"Insufficient available stock for {product_id} in {zone_id}: "
                    f"requested change would produce {new_available}"
                )
            if new_reserved < 0:
                raise InvalidStateTransition(
                    f"Insufficient reserved stock for {product_id} in {zone_id}: "
                    f"requested change would produce {new_reserved}"
                )

            supplier_id = old_supplier
            if change["set_supplier"]:
                supplier_id = change["supplier_id"]

            aggregate_deltas[product_id][0] += new_available - old_available
            aggregate_deltas[product_id][1] += new_reserved - old_reserved
            batch.add(
                self.statements["product_zone"],
                (
                    product_id,
                    zone_id,
                    new_available,
                    new_reserved,
                    supplier_id,
                    event_timestamp,
                ),
            )
            batch.add(
                self.statements["zone"],
                (zone_id, product_id, new_available, new_reserved, event_timestamp),
            )

        for product_id, (available_delta, reserved_delta) in aggregate_deltas.items():
            row = product_rows[product_id]
            old_available = int(row.total_available) if row else 0
            old_reserved = int(row.total_reserved) if row else 0
            new_available = old_available + available_delta
            new_reserved = old_reserved + reserved_delta
            if new_available < 0 or new_reserved < 0:
                raise InvalidStateTransition(f"Aggregate inventory would become negative for {product_id}")
            batch.add(
                self.statements["product"],
                (product_id, new_available, new_reserved, event_timestamp),
            )
            batch.add(
                self.statements["history"],
                (
                    product_id,
                    event_timestamp,
                    event_id,
                    event_type,
                    event.get("zone_id") or event.get("from_zone_id"),
                    event.get("quantity") or event.get("counted_quantity"),
                    "APPLIED",
                ),
            )

        if order_status == "CREATED":
            batch.add(self.statements["order"], (order_id, "CREATED", event_timestamp))
            for item in order_items:
                batch.add(
                    self.statements["order_item"],
                    (order_id, item["product_id"], item["zone_id"], item["quantity"]),
                )
        elif order_status == "COMPLETED":
            batch.add(self.statements["order_status"], ("COMPLETED", order_id))

        batch.add(
            self.statements["processed"],
            (event_id, datetime.now(timezone.utc), "APPLIED"),
        )
        self.session.execute(batch)
        return "applied"

    def close(self) -> None:
        self.cluster.shutdown()
