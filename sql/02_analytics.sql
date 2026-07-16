-- STEP 9: Business analytics SQL
-- This is what a manager / BI dashboard actually runs against PostgreSQL -
-- they never touch Spark or the raw CSVs, they just query the warehouse.

-- 1) Total revenue across the whole cleaned dataset
SELECT COUNT(*) AS total_orders, SUM(revenue) AS total_revenue
FROM fact_orders;

-- 2) Revenue by city (joins fact -> dim_customer)
SELECT c.city, SUM(f.revenue) AS revenue, COUNT(*) AS orders
FROM fact_orders f
JOIN dim_customer c ON f.customer_id = c.customer_id
GROUP BY c.city
ORDER BY revenue DESC;

-- 3) Revenue by category vs unit volume - this is the query that surfaces
--    the "one category drives most revenue despite even unit volume" insight
SELECT p.category,
       SUM(f.quantity)                         AS units_sold,
       SUM(f.revenue)                          AS revenue,
       ROUND(100.0 * SUM(f.revenue) / SUM(SUM(f.revenue)) OVER (), 2) AS pct_of_total_revenue
FROM fact_orders f
JOIN dim_product p ON f.product_id = p.product_id
GROUP BY p.category
ORDER BY revenue DESC;

-- 4) Top 10 products by revenue
SELECT p.product_name, p.category, SUM(f.revenue) AS revenue
FROM fact_orders f
JOIN dim_product p ON f.product_id = p.product_id
GROUP BY p.product_name, p.category
ORDER BY revenue DESC
LIMIT 10;

-- 5) Monthly sales trend
SELECT DATE_TRUNC('month', order_date)::date AS month, SUM(revenue) AS revenue
FROM fact_orders
GROUP BY 1
ORDER BY 1;

-- 6) Data-quality summary, for the "1% invalid entries removed" line in the interview
SELECT dq_flag, COUNT(*) AS rows
FROM quarantine_orders
GROUP BY dq_flag
ORDER BY rows DESC;
