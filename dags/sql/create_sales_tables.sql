-- ============================================================
-- Target tables for the sales pipeline (database: sales_dw)
-- Safe to run many times: IF NOT EXISTS = "only create if missing".
-- The DAG runs this file as its first task.
-- ============================================================

-- One row per clean order
CREATE TABLE IF NOT EXISTS sales (
    order_id        VARCHAR(40)    PRIMARY KEY,
    order_date      TIMESTAMP      NOT NULL,
    customer_id     VARCHAR(20)    NOT NULL,
    customer_name   VARCHAR(100)   NOT NULL,
    city            VARCHAR(50)    NOT NULL,
    product_id      VARCHAR(10)    NOT NULL,
    product_name    VARCHAR(100)   NOT NULL,
    category        VARCHAR(50)    NOT NULL,
    quantity        INTEGER        NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(12, 0) NOT NULL CHECK (unit_price > 0),
    total_amount    NUMERIC(12, 0) NOT NULL CHECK (total_amount > 0),
    payment_method  VARCHAR(30)    NOT NULL,
    source_file     VARCHAR(200)   NOT NULL,
    loaded_at       TIMESTAMP      NOT NULL DEFAULT now()
);

-- Dashboards filter and group by date, so index it
CREATE INDEX IF NOT EXISTS idx_sales_order_date ON sales (order_date);

-- One row per processed file: the cleaning "before / after" evidence
CREATE TABLE IF NOT EXISTS sales_load_log (
    load_id             SERIAL        PRIMARY KEY,
    source_file         VARCHAR(200)  NOT NULL,
    rows_read           INTEGER       NOT NULL,
    duplicates_dropped  INTEGER       NOT NULL,
    rows_rejected       INTEGER       NOT NULL,
    rows_loaded         INTEGER       NOT NULL,
    loaded_at           TIMESTAMP     NOT NULL DEFAULT now()
);
