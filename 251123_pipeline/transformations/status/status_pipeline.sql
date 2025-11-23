-- Step 1: Create the streaming bronze table
CREATE OR REFRESH STREAMING TABLE bronze_db.bronze_status
COMMENT 'Ingest raw data from the source'
TBLPROPERTIES (
  'quality' = 'bronze',
  'pipelines.reset.allow' = 'false'
)
AS
SELECT
    *,
    current_timestamp() as ingestion_time,
    _metadata.file_name AS source_file
FROM STREAM read_files(
    '/Volumes/workspace/default/learning/pip_status_src_dataset',
    format => 'json'
);

-- Step 2: Create the streaming silver table (ensure this runs after bronze)
CREATE OR REFRESH STREAMING TABLE silver_db.silver_status
(
    --CONSTRAINT valid_date EXPECT (date(timestamp(order_timestamp)) > current_date()) ON VIOLATION DROP ROW,
    CONSTRAINT valid_order_status EXPECT (order_status IN ('on the way', 'delivered', 'preparing', 'placed', 'canceled'))
)
COMMENT 'Silver with order status info'
TBLPROPERTIES ('quality' = 'silver')
AS
SELECT
    order_id,
    order_status,
    timestamp(status_timestamp) AS status_ts
FROM STREAM bronze_db.bronze_status;

-- Step 3: Ensure silver_db.silver_orders exists before joining
-- If not already created, define silver_db.silver_orders here or before this pipeline

-- Step 4: Create the materialized view joining the order and status silver tables
CREATE OR REFRESH MATERIALIZED VIEW gold_db.gold_full_orders_info
COMMENT 'Joining order and status tables to get full info for each order'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  orders.order_id,
  orders.order_ts,
  status.order_status,
  status.status_ts
FROM silver_db.silver_orders orders
JOIN silver_db.silver_status status
ON orders.order_id = status.order_id;

-- Step 5: Create MVs for canceled and delivered orders
CREATE OR REFRESH MATERIALIZED VIEW gold_db.gold_canceled_orders
COMMENT 'MV to get canceled orders'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  order_id,
  order_ts,
  order_status,
  status_ts,
  datediff(day, order_ts, status_ts) as days_to_cancel
FROM gold_db.gold_full_orders_info
WHERE order_status = 'canceled';

CREATE OR REFRESH MATERIALIZED VIEW gold_db.gold_delivered_orders
COMMENT 'MV to get delivered orders'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
  order_id,
  order_ts,
  order_status,
  status_ts,
  datediff(day, order_ts, status_ts) as days_to_deliver
FROM gold_db.gold_full_orders_info
WHERE order_status = 'delivered';