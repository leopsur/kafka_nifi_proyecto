CREATE TABLE IF NOT EXISTS orders (
    order_id VARCHAR(30) PRIMARY KEY,
    customer_email VARCHAR(128) NOT NULL,
    channel VARCHAR(20) NOT NULL,
    table_number INT,
    items_count INT NOT NULL,
    subtotal NUMERIC(10, 2) NOT NULL,
    event_timestamp VARCHAR(40),
    ingested_at VARCHAR(40)
);

CREATE TABLE IF NOT EXISTS kitchen_events (
    event_id VARCHAR(30) PRIMARY KEY,
    order_id VARCHAR(30) NOT NULL,
    station VARCHAR(20) NOT NULL,
    status VARCHAR(20) NOT NULL,
    prep_time_sec INT,
    event_timestamp VARCHAR(40)
);

CREATE TABLE IF NOT EXISTS payments (
    payment_id VARCHAR(30) PRIMARY KEY,
    order_id VARCHAR(30) NOT NULL,
    payment_method VARCHAR(20) NOT NULL,
    amount NUMERIC(10, 2) NOT NULL,
    tip NUMERIC(10, 2),
    status VARCHAR(20) NOT NULL,
    event_timestamp VARCHAR(40)
);
