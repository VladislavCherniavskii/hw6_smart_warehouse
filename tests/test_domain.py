import unittest
from datetime import datetime, timezone

from common.domain import EventValidationError, normalize_event, parse_event_timestamp


class DomainValidationTests(unittest.TestCase):
    def test_v1_received_defaults_supplier_to_none_at_consumer_boundary(self):
        event = normalize_event(
            {
                "event_id": "e-1",
                "event_type": "PRODUCT_RECEIVED",
                "event_timestamp": "2026-12-03T10:00:00Z",
                "product_id": "SKU-1",
                "zone_id": "ZONE-A",
                "quantity": 10,
            }
        )
        self.assertEqual(event["event_type"], "PRODUCT_RECEIVED")
        self.assertEqual(event["quantity"], 10)
        self.assertIsNone(event.get("supplier_id"))
        self.assertEqual(event["event_timestamp"].tzinfo, timezone.utc)

    def test_negative_quantity_is_rejected(self):
        with self.assertRaisesRegex(EventValidationError, "positive integer"):
            normalize_event(
                {
                    "event_id": "bad-1",
                    "event_type": "PRODUCT_SHIPPED",
                    "event_timestamp": "2026-12-03T10:00:00Z",
                    "product_id": "SKU-1",
                    "zone_id": "ZONE-A",
                    "quantity": -5,
                }
            )

    def test_move_requires_different_zones(self):
        with self.assertRaisesRegex(EventValidationError, "must be different"):
            normalize_event(
                {
                    "event_id": "move-1",
                    "event_type": "PRODUCT_MOVED",
                    "event_timestamp": "2026-12-03T10:00:00Z",
                    "product_id": "SKU-1",
                    "from_zone_id": "ZONE-A",
                    "to_zone_id": "ZONE-A",
                    "quantity": 1,
                }
            )

    def test_order_created_validates_each_position(self):
        event = normalize_event(
            {
                "event_id": "order-1",
                "event_type": "ORDER_CREATED",
                "event_timestamp": "2026-12-03T10:00:00Z",
                "order_id": "ORDER-1",
                "items": [{"product_id": "SKU-1", "zone_id": "ZONE-A", "quantity": 3}],
            }
        )
        self.assertEqual(event["items"][0]["quantity"], 3)

    def test_inventory_count_allows_zero_but_not_negative(self):
        event = normalize_event(
            {
                "event_id": "count-1",
                "event_type": "INVENTORY_COUNTED",
                "event_timestamp": "2026-12-03T10:00:00Z",
                "product_id": "SKU-1",
                "zone_id": "ZONE-A",
                "counted_quantity": 0,
            }
        )
        self.assertEqual(event["counted_quantity"], 0)
        with self.assertRaises(EventValidationError):
            normalize_event(
                {
                    "event_id": "count-2",
                    "event_type": "INVENTORY_COUNTED",
                    "event_timestamp": "2026-12-03T10:00:00Z",
                    "product_id": "SKU-1",
                    "zone_id": "ZONE-A",
                    "counted_quantity": -1,
                }
            )

    def test_order_created_merges_duplicate_product_zone_lines(self):
        event = normalize_event(
            {
                "event_id": "order-merged-1",
                "event_type": "ORDER_CREATED",
                "event_timestamp": "2026-12-03T10:00:00Z",
                "order_id": "ORDER-MERGED",
                "items": [
                    {"product_id": "SKU-1", "zone_id": "ZONE-A", "quantity": 2},
                    {"product_id": "SKU-1", "zone_id": "ZONE-A", "quantity": 4},
                ],
            }
        )
        self.assertEqual(len(event["items"]), 1)
        self.assertEqual(event["items"][0]["quantity"], 6)

    def test_naive_timestamp_is_assumed_utc(self):
        self.assertEqual(
            parse_event_timestamp("2026-12-03T10:00:00"),
            datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc),
        )


if __name__ == "__main__":
    unittest.main()
