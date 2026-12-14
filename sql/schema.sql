-- dataset scaffold
CREATE SCHEMA IF NOT EXISTS etl_demo;
CREATE SCHEMA IF NOT EXISTS etl_demo.bronze;

-- Bronze: raw mirror of customers
CREATE TABLE IF NOT EXISTS etl_demo.bronze.customers (
  cust_id                  STRING,
  first_name               STRING,
  last_name                STRING,
  country                  STRING);

-- Silver: customers_scd2
CREATE TABLE IF NOT EXISTS etl_demo.customers_scd2 (
  cust_id                  STRING    ,
  first_name               STRING    ,
  last_name                STRING    ,
  country                  STRING    ,
  version                  INTEGER   ,
  valid_from               DATE      ,
  valid_to                 DATE      ,
  is_active                INTEGER   )
CLUSTER BY cust_id;

-- Bronze: raw mirror of products
CREATE TABLE IF NOT EXISTS etl_demo.bronze.products (
  product_id               STRING,
  product_name             STRING,
  category                 STRING,
  unit_price               STRING);

-- Silver: products
CREATE TABLE IF NOT EXISTS etl_demo.products (
  product_id               STRING    ,
  product_name             STRING    ,
  category                 STRING    ,
  unit_price               FLOAT64   );
INSERT INTO etl_demo.products
SELECT b.product_id,
       b.product_name,
       b.category,
       CAST(b.unit_price AS FLOAT64)
FROM etl_demo.bronze.products AS b
WHERE COALESCE(CAST(b.unit_price AS FLOAT64), 0) >= 0;

-- Bronze: raw mirror of orders
CREATE TABLE IF NOT EXISTS etl_demo.bronze.orders (
  order_id                 STRING,
  order_date               STRING,
  cust_id                  STRING,
  product_id               STRING,
  quantity                 STRING,
  unit_price               STRING,
  status                   STRING);

-- Silver: orders_clean
CREATE TABLE IF NOT EXISTS etl_demo.orders_clean (
  order_id                 STRING    ,
  order_date               DATE      ,
  cust_id                  STRING    ,
  product_id               STRING    ,
  quantity                 INTEGER   ,
  unit_price               FLOAT64   ,
  status                   STRING    ,
  extended_amount          FLOAT64   );
INSERT INTO etl_demo.orders_clean
SELECT b.order_id,
       DATE(b.order_date),
       b.cust_id,
       b.product_id,
       CAST(b.quantity AS INT64),
       CAST(b.unit_price AS FLOAT64),
       UPPER(TRIM(COALESCE(b.status, ''))) AS status,
       ROUND((quantity * unit_price), 2) AS extended_amount
FROM etl_demo.bronze.orders AS b
WHERE COALESCE(CAST(b.quantity AS FLOAT64), 0) >= 1;

-- Gold: revenue_by_country_month (kind=temporal_revenue)
CREATE TABLE IF NOT EXISTS etl_demo.revenue_by_country_month AS
SELECT c.country AS country,
       ROUND(SUM(o.extended_amount), 2) AS revenue
FROM etl_demo.orders_clean o
JOIN etl_demo.customers_scd2 c
  ON o.cust_id = c.cust_id
 AND o.order_date BETWEEN c.valid_from AND c.valid_to
WHERE o.status IN ('SHIPPED','DELIVERED')
GROUP BY c.country
ORDER BY revenue DESC;

-- Gold: orders_by_category (kind=category_summary)
CREATE TABLE IF NOT EXISTS etl_demo.orders_by_category AS
SELECT p.category AS category,
       ROUND(SUM(o.extended_amount), 2) AS revenue,
       COUNT(*) AS orders
FROM etl_demo.orders_clean o
JOIN etl_demo.products p ON o.product_id = p.product_id
WHERE o.status IN ('SHIPPED','DELIVERED')
GROUP BY p.category
ORDER BY revenue DESC;
