-- Source schema. Runs once, when the Postgres volume is empty.
\set ON_ERROR_STOP on
\getenv debezium_password DEBEZIUM_PASSWORD
\getenv monitor_password MONITOR_PASSWORD

CREATE SCHEMA shop;

CREATE TABLE shop.customers (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    full_name  text        NOT NULL,
    email      text        NOT NULL,
    segment    text        NOT NULL CHECK (segment IN ('RETAIL', 'PREMIUM', 'BUSINESS')),
    country    char(2)     NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- All amounts are in one currency, so they can be added up.
CREATE TABLE shop.orders (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id bigint         NOT NULL REFERENCES shop.customers (id),
    status      text           NOT NULL DEFAULT 'NEW'
                CHECK (status IN ('NEW', 'PAID', 'SHIPPED', 'DELIVERED', 'CANCELLED')),
    -- numeric accepts NaN, and NaN >= 0 is true in Postgres
    amount      numeric(12, 2) NOT NULL CHECK (amount >= 0 AND amount <> 'NaN'),
    -- The service cannot read 'infinity' as a point in time
    created_at  timestamptz    NOT NULL DEFAULT now() CHECK (isfinite(created_at)),
    paid_at     timestamptz    CHECK (isfinite(paid_at)),
    CHECK (status IN ('NEW', 'CANCELLED') OR paid_at IS NOT NULL)
);
CREATE INDEX orders_customer_id ON shop.orders (customer_id);

-- By default Postgres logs only the key of a deleted row. The totals need the customer and the
-- amount of a deleted order, so orders log the whole row. Customers keep the default.
ALTER TABLE shop.orders REPLICA IDENTITY FULL;

-- Created here, so that the Debezium user needs no right to create publications.
CREATE PUBLICATION shop_publication FOR TABLE shop.orders, shop.customers;

CREATE ROLE debezium LOGIN REPLICATION PASSWORD :'debezium_password';
GRANT USAGE ON SCHEMA shop TO debezium;
GRANT SELECT ON shop.orders TO debezium;
-- Not the name, the email or any column added later. Same list as in connect/shop-connector.json.
GRANT SELECT (id, segment, country, created_at) ON shop.customers TO debezium;

-- For the metrics exporter: may read statistics, not the tables.
CREATE ROLE monitor LOGIN PASSWORD :'monitor_password';
GRANT pg_monitor TO monitor;
