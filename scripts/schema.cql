CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {
    'class': 'NetworkTopologyStrategy',
    'datacenter1': 3
}
AND durable_writes = true;

USE warehouse;

-- Query: one product in one zone; partition by product, cluster by zone.
CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    supplier_id text,
    last_event_timestamp timestamp,
    PRIMARY KEY ((product_id), zone_id)
);

-- Query: pre-aggregated stock for a product across all zones.
CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id text PRIMARY KEY,
    total_available bigint,
    total_reserved bigint,
    last_event_timestamp timestamp
);

-- Query: all products stored in a particular zone.
CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    last_event_timestamp timestamp,
    PRIMARY KEY ((zone_id), product_id)
);

-- Idempotency marker is written in the same logged batch as the projection.
CREATE TABLE IF NOT EXISTS processed_events (
    event_id text PRIMARY KEY,
    processed_at timestamp,
    result text
);

-- Audit history, partitioned by product and sorted newest-first.
CREATE TABLE IF NOT EXISTS event_history (
    product_id text,
    event_timestamp timestamp,
    event_id text,
    event_type text,
    zone_id text,
    quantity bigint,
    processing_result text,
    PRIMARY KEY ((product_id), event_timestamp, event_id)
) WITH CLUSTERING ORDER BY (event_timestamp DESC, event_id ASC);

CREATE TABLE IF NOT EXISTS orders_by_id (
    order_id text PRIMARY KEY,
    status text,
    created_at timestamp
);

CREATE TABLE IF NOT EXISTS order_items_by_id (
    order_id text,
    product_id text,
    zone_id text,
    quantity bigint,
    PRIMARY KEY ((order_id), product_id, zone_id)
);
