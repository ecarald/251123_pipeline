-----------------------------------------------------
-- Here my SQL code to define the customers pipeline
-----------------------------------------------------
-- Step 1: Create the streaming bronze table from the source data being the JSON file in the 'source' volume
-- Remember: I previously defined the vble 'source' as '/Volumes/workspace/default/learning/customers_src_dataset/' in Settings
CREATE OR REFRESH STREAMING TABLE bronze_db.customers_bronze
COMMENT 'Ingest raw data from the source'
TBLPROPERTIES (
  'quality' = 'bronze'
  -- 'pipelines.reset.allow' = 'false'
)
AS
SELECT
    *,
    current_timestamp() as ingestion_time,
    _metadata.file_name AS source_file
FROM STREAM read_files( -- performs incremental reads with checkpoints
    '${data_source}/pip_customers_src_dataset',
    format => 'json'
);

-- Step 2: Create the streaming silver table using Auto CDC
CREATE OR REFRESH STREAMING TABLE silver_db.customers_silver -- empty table
COMMENT 'SDC Type 1 Historical customer data';

CREATE FLOW scd_type1_flow AS
AUTO CDC INTO silver_db.customers_silver -- target table to update with SDC Type 1
FROM STREAM bronze_db.customers_bronze -- source records to determine insert, updates or deletes
KEYS (customer_id) -- primary key for identifying records
APPLY AS DELETE WHEN operation = 'DELETE' -- handles deletes from the source to the target
SEQUENCE BY ingestion_time -- defines order of operations for applying changes
COLUMNS * EXCEPT (operation, ingestion_time, _rescued_data, source_file) -- select columns to apply to the target
STORED AS SCD TYPE 1; -- Default option. No need to code it, but remember Type 1 => no history