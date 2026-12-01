CREATE TABLE IF NOT EXISTS orders (
    id SERIAL PRIMARY KEY,
    order_id VARCHAR(20) NOT NULL,
    customer_email VARCHAR(120),
    sku VARCHAR(30),
    amount NUMERIC(10, 2),
    status VARCHAR(20),
    updated_at TIMESTAMPTZ NOT NULL
);