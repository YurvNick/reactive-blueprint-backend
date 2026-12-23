CREATE KEYSPACE IF NOT EXISTS shop
    WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS shop.catalog_item (
    sku text PRIMARY KEY,
    price_minor bigint,
    requires_approval boolean
);

CREATE TABLE IF NOT EXISTS shop.shop_reservation (
    order_id text PRIMARY KEY,
    sku text,
    quantity int,
    state text
);

INSERT INTO shop.catalog_item (sku, price_minor, requires_approval)
    VALUES ('book', 1500, false) IF NOT EXISTS;
INSERT INTO shop.catalog_item (sku, price_minor, requires_approval)
    VALUES ('camera', 40000, true) IF NOT EXISTS;
