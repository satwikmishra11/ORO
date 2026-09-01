CREATE DATABASE order_db;
CREATE DATABASE payment_db;
CREATE DATABASE inventory_db;
CREATE DATABASE shipping_db;

\c order_db
CREATE TABLE IF NOT EXISTS processed_events (
    event_id UUID NOT NULL,
    consumer_name VARCHAR(255) NOT NULL,
    processed_at TIMESTAMP NOT NULL,
    PRIMARY KEY (event_id, consumer_name)
);

\c payment_db
CREATE TABLE IF NOT EXISTS processed_events (
    event_id UUID NOT NULL,
    consumer_name VARCHAR(255) NOT NULL,
    processed_at TIMESTAMP NOT NULL,
    PRIMARY KEY (event_id, consumer_name)
);

CREATE TABLE IF NOT EXISTS customer_balances (
    id UUID PRIMARY KEY,
    customer_id VARCHAR(255) NOT NULL,
    balance DECIMAL(19, 2) NOT NULL
);

INSERT INTO customer_balances (id, customer_id, balance) 
VALUES ('c0a80121-7f89-4e78-9012-3456789abcde', 'CUST-100', 5000.00) 
ON CONFLICT DO NOTHING;

\c inventory_db
CREATE TABLE IF NOT EXISTS processed_events (
    event_id UUID NOT NULL,
    consumer_name VARCHAR(255) NOT NULL,
    processed_at TIMESTAMP NOT NULL,
    PRIMARY KEY (event_id, consumer_name)
);

CREATE TABLE IF NOT EXISTS product_stock (
    product_id UUID PRIMARY KEY,
    available_qty INT NOT NULL,
    reserved_qty INT NOT NULL
);

INSERT INTO product_stock (product_id, available_qty, reserved_qty)
VALUES 
    ('11111111-1111-1111-1111-111111111111', 100, 0),
    ('22222222-2222-2222-2222-222222222222', 50, 0),
    ('33333333-3333-3333-3333-333333333333', 10, 0)
ON CONFLICT DO NOTHING;

\c shipping_db
CREATE TABLE IF NOT EXISTS processed_events (
    event_id UUID NOT NULL,
    consumer_name VARCHAR(255) NOT NULL,
    processed_at TIMESTAMP NOT NULL,
    PRIMARY KEY (event_id, consumer_name)
);

CREATE TABLE IF NOT EXISTS shipments (
    order_id UUID PRIMARY KEY,
    status VARCHAR(255) NOT NULL,
    created_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS shipping_order_cache (
    order_id UUID PRIMARY KEY,
    shipping_address TEXT NOT NULL
);
