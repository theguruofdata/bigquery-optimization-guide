-- ============================================
-- BigQuery Table Partitioning Strategies
-- Author: Gurushree MS | github.com/theguruofdata
-- ============================================

-- ✅ 1. DATE PARTITIONING (Most Common)
-- Partition by ingestion date — best for event/log tables

CREATE OR REPLACE TABLE `project.dataset.events_partitioned`
PARTITION BY DATE(event_timestamp)
AS
SELECT * FROM `project.dataset.events_raw`;

-- 💡 WHY: Queries filtering by date scan ONLY relevant partitions
-- instead of the entire table → massive cost & performance gains

-- -----------------------------------------------

-- ✅ 2. INTEGER RANGE PARTITIONING
-- Best for tables with numeric IDs or age buckets

CREATE OR REPLACE TABLE `project.dataset.customers_partitioned`
PARTITION BY RANGE_BUCKET(customer_id, GENERATE_ARRAY(0, 100000, 1000))
AS
SELECT * FROM `project.dataset.customers_raw`;

-- 💡 WHY: Evenly distributes data across partitions
-- avoids hotspots on high-cardinality integer keys

-- -----------------------------------------------

-- ✅ 3. MONTHLY PARTITIONING
-- Best for large historical tables

CREATE OR REPLACE TABLE `project.dataset.sales_monthly`
PARTITION BY DATE_TRUNC(sale_date, MONTH)
OPTIONS (
  partition_expiration_days = 365,  -- auto-delete partitions after 1 year
  require_partition_filter = TRUE   -- force users to always filter by partition
)
AS
SELECT * FROM `project.dataset.sales_raw`;

-- 💡 WHY: require_partition_filter = TRUE prevents accidental full
-- table scans — critical for cost control on large tables

-- -----------------------------------------------

-- ✅ 4. CHECK PARTITION PRUNING IS WORKING
-- Always verify your query is using partition pruning

-- ❌ BAD — no partition filter, scans entire table
SELECT * FROM `project.dataset.events_partitioned`
WHERE EXTRACT(YEAR FROM event_timestamp) = 2024;

-- ✅ GOOD — partition filter applied, scans only relevant partitions
SELECT * FROM `project.dataset.events_partitioned`
WHERE DATE(event_timestamp) BETWEEN '2024-01-01' AND '2024-12-31';

-- -----------------------------------------------

-- ✅ 5. PARTITION METADATA — CHECK TABLE PARTITION STATS
SELECT
  table_name,
  partition_id,
  total_rows,
  total_logical_bytes / POW(1024, 3) AS size_gb,
  last_modified_time
FROM `project.dataset.INFORMATION_SCHEMA.PARTITIONS`
WHERE table_name = 'events_partitioned'
ORDER BY partition_id DESC;

-- 💡 WHY: Monitor partition sizes to detect skew or
-- unexpectedly large partitions early