CREATE KEYSPACE IF NOT EXISTS warehouse
    WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    warehouse_id text,
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    reserved_for_orders bigint,
    PRIMARY KEY ((warehouse_id, product_id, zone_id))
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    warehouse_id text,
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    total_available bigint STATIC,
    total_reserved bigint STATIC,
    last_event_at timestamp STATIC,
    last_event_offset bigint STATIC,
    PRIMARY KEY ((warehouse_id, product_id), zone_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    warehouse_id text,
    zone_id text,
    product_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    PRIMARY KEY ((warehouse_id, zone_id), product_id)
);

CREATE TABLE IF NOT EXISTS warehouse.orders_by_id (
    warehouse_id text,
    order_id text,
    status text,
    positions text,
    last_event_at timestamp,
    last_event_offset bigint,
    PRIMARY KEY ((warehouse_id, order_id))
);

CREATE TABLE IF NOT EXISTS warehouse.events_by_id (
    warehouse_id text,
    event_id uuid,
    event_type text,
    occurred_at timestamp,
    schema_version int,
    source_partition int,
    source_offset bigint,
    mutation_plan text,
    result text,
    confirmed boolean,
    PRIMARY KEY ((warehouse_id, event_id))
);
