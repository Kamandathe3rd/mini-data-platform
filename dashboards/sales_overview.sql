-- =====================================================================
-- Metabase dashboard: "Rwanda Online Store - Sales Overview"
-- Collection: Rwanda Sales     Database: Rwanda Sales DW (sales_dw)
-- Metabase connects as the read-only user metabase_reader.
--
-- {{order_date}} is a Metabase FIELD FILTER (mapped to Sales -> Order Date)
-- wired to the dashboard filter "Order date". With no date chosen,
-- Metabase replaces it with 1 = 1 (all rows). Because of this syntax,
-- the queries below run in Metabase, not directly in psql.
--
-- Layout:  Row 1  four Number cards (KPIs + load rate)
--          Row 2  revenue trend (full width)
--          Row 3  revenue by category | payment method mix
--          Row 4  top 5 products      | orders by city
--          Row 5  data quality: load log table | problems per file
-- =====================================================================


-- ---------------------------------------------------------------------
-- 1. KPI - Total revenue (RWF)          Number, suffix " RWF"
--    Filter: Order date                 Insight: <your sentence>
-- ---------------------------------------------------------------------
SELECT SUM(total_amount) AS total_revenue_rwf
FROM sales
WHERE {{order_date}};


-- ---------------------------------------------------------------------
-- 2. KPI - Orders                       Number
--    Filter: Order date                 Insight: <your sentence>
-- ---------------------------------------------------------------------
SELECT COUNT(*) AS orders
FROM sales
WHERE {{order_date}};


-- ---------------------------------------------------------------------
-- 3. KPI - Average order value (RWF)    Number, suffix " RWF"
--    Definition: revenue / orders       Filter: Order date
--    Insight: <your sentence>
-- ---------------------------------------------------------------------
SELECT ROUND(SUM(total_amount) / COUNT(*)) AS avg_order_value_rwf
FROM sales
WHERE {{order_date}};


-- ---------------------------------------------------------------------
-- 4. Data quality - Load rate (%)       Number, suffix "%"
--    Filter: NOT wired (about files arriving, not order dates)
--    Insight: <your sentence>
-- ---------------------------------------------------------------------
SELECT ROUND(100.0 * SUM(rows_loaded) / SUM(rows_read), 1) AS pct_rows_loaded
FROM sales_load_log;


-- ---------------------------------------------------------------------
-- 5. Trend - Revenue by day             Line (x: order_day, y: revenue)
--    Filter: Order date                 Insight: <your sentence>
-- ---------------------------------------------------------------------
SELECT CAST(order_date AS date) AS order_day,
       SUM(total_amount) AS revenue_rwf
FROM sales
WHERE {{order_date}}
GROUP BY order_day
ORDER BY order_day;


-- ---------------------------------------------------------------------
-- 6. Revenue by category                Row chart
--    Filter: Order date                 Insight: <your sentence>
-- ---------------------------------------------------------------------
SELECT category,
       SUM(total_amount) AS revenue_rwf
FROM sales
WHERE {{order_date}}
GROUP BY category
ORDER BY revenue_rwf DESC;


-- ---------------------------------------------------------------------
-- 7. Payment method mix                 Pie (donut)
--    Filter: Order date                 Insight: <your sentence>
-- ---------------------------------------------------------------------
SELECT payment_method,
       COUNT(*) AS orders
FROM sales
WHERE {{order_date}}
GROUP BY payment_method
ORDER BY orders DESC;


-- ---------------------------------------------------------------------
-- 8. Top 5 products by revenue          Table
--    Filter: Order date                 Insight: <your sentence>
-- ---------------------------------------------------------------------
SELECT product_name,
       SUM(quantity) AS units_sold,
       SUM(total_amount) AS revenue_rwf
FROM sales
WHERE {{order_date}}
GROUP BY product_name
ORDER BY revenue_rwf DESC
LIMIT 5;


-- ---------------------------------------------------------------------
-- 9. Orders by city                     Bar
--    Filter: Order date
--    Insight: <your sentence> ("Unknown" = blank city, kept by rule 9)
-- ---------------------------------------------------------------------
SELECT city,
       COUNT(*) AS orders
FROM sales
WHERE {{order_date}}
GROUP BY city
ORDER BY orders DESC;


-- ---------------------------------------------------------------------
-- 10. Data quality - Load log by file   Table
--     Filter: NOT wired                 Insight: <your sentence>
-- ---------------------------------------------------------------------
SELECT source_file,
       rows_read,
       duplicates_dropped,
       rows_rejected,
       rows_loaded,
       ROUND(100.0 * rows_loaded / rows_read, 1) AS pct_loaded,
       loaded_at
FROM sales_load_log
ORDER BY loaded_at DESC;


-- ---------------------------------------------------------------------
-- 11. Data quality - Problems per file  Bar, stacked
--     Filter: NOT wired                 Insight: <your sentence>
-- ---------------------------------------------------------------------
SELECT source_file,
       duplicates_dropped,
       rows_rejected
FROM sales_load_log
ORDER BY source_file;


-- ---------------------------------------------------------------------
-- Health check (run in psql, not on the dashboard):
-- the load log and the sales table must always agree.
-- ---------------------------------------------------------------------
-- SELECT (SELECT SUM(rows_loaded) FROM sales_load_log) AS log_says,
--        (SELECT COUNT(*) FROM sales) AS table_has;
