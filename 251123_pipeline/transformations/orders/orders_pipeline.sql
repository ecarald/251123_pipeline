--------------------------------------------------------------------------------
-- Here my SQL code to define the orders pipeline
-- Adding comments and table properties to objects to increase the readability
-------------------------------------------------------------------------------

-- Step 1: JSON -> Bronze
-- Create the streaming bronze table from ingesting the source data
-- Remember: I previously defined the vble 'source' as '/Volumes/workspace/default/learning/' in Settings
CREATE OR REFRESH STREAMING TABLE bronze_db.bronze_orders
COMMENT 'Ingest raw data from the source'
TBLPROPERTIES (
  'quality' = 'bronze'
  --'pipelines.reset.allow' = 'false'
)
AS
SELECT
    *,
    current_timestamp() as ingestion_time,
    _metadata.file_name AS source_file
FROM STREAM read_files( -- performs incremental reads with checkpoints
    '/Volumes/workspace/default/learning/pip_orders_src_dataset',
    format => 'json'
);


-- Step 2: Create the streaming silver table with data expectations
-- ToDo: When building customer pipeline, remember to create silver with Auto CDC
CREATE OR REFRESH STREAMING TABLE silver_db.silver_orders
(
    -- Check for a 'Y' or 'N' in the notifications column, returns a warning
    CONSTRAINT valid_notification EXPECT (notifications IN ('Y', 'N')),
    -- Drop row if invalid date
    --CONSTRAINT valid_date EXPECT (date(timestamp(order_timestamp)) > current_date()) ON VIOLATION DROP ROW,
    -- Fail pipeline if null
    CONSTRAINT valid_customer_id EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Silver clean orders table'
TBLPROPERTIES ('quality' = 'silver')
AS
SELECT
    order_id,
    timestamp(order_timestamp) AS order_ts,
    customer_id,
    notifications
FROM STREAM bronze_db.bronze_orders;


-- Step 3: Create the materialized view aggregation from the silver_order table
CREATE OR REFRESH MATERIALIZED VIEW gold_db.gold_orders_by_date
COMMENT 'Aggregated orders by date for downstream analysis'
TBLPROPERTIES ('quality' = 'gold')
AS
SELECT
    date(order_ts) AS order_date,
    count(*) AS total_orders
FROM silver_db.silver_orders
GROUP BY date(order_ts);