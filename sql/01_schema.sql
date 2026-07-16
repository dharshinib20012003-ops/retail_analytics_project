-- STEP 8 (schema side): Dimensional model in PostgreSQL (AWS RDS in production)
-- Classic star schema: one fact table + conformed dimensions, so SQL analytics
-- (Step 9) and BI tools can do simple joins instead of re-deriving business
-- logic every time.

DROP TABLE IF EXISTS fact_orders;
DROP TABLE IF EXISTS dim_customer;
DROP TABLE IF EXISTS dim_product;
DROP TABLE IF EXISTS dim_store;
DROP TABLE IF EXISTS quarantine_orders;

CREATE TABLE dim_customer (
    customer_id     INT PRIMARY KEY,
    customer_name   VARCHAR(120),
    city            VARCHAR(60),
    signup_date     DATE
);

CREATE TABLE dim_product (
    product_id      INT PRIMARY KEY,
    product_name    VARCHAR(120),
    category        VARCHAR(60),
    unit_price      NUMERIC(12,2)
);

CREATE TABLE dim_store (
    store_id        INT PRIMARY KEY,
    store_name      VARCHAR(60),
    city            VARCHAR(60)
);

CREATE TABLE fact_orders (
    order_id        BIGINT PRIMARY KEY,
    order_date      DATE,
    customer_id     INT REFERENCES dim_customer(customer_id),
    product_id      INT REFERENCES dim_product(product_id),
    store_id        INT REFERENCES dim_store(store_id),
    quantity        INT,
    unit_price      NUMERIC(12,2),
    revenue         NUMERIC(14,2)
);

CREATE TABLE quarantine_orders (
    order_id        BIGINT,
    customer_id     DOUBLE PRECISION,
    product_id      INT,
    quantity        INT,
    price           DOUBLE PRECISION,
    store_id        INT,
    order_date      DATE,
    dq_flag         VARCHAR(40)
);

-- indexes that the analytics queries in 04_analytics.sql actually benefit from
CREATE INDEX idx_fact_orders_date     ON fact_orders(order_date);
CREATE INDEX idx_fact_orders_product  ON fact_orders(product_id);
CREATE INDEX idx_fact_orders_customer ON fact_orders(customer_id);
