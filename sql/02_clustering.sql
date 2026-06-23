-- ============================================
-- BigQuery Clustering Strategies
-- Author: Gurushree MS | github.com/theguruofdata
-- ============================================

-- ✅ 1. BASIC CLUSTERING
-- Cluster by columns most used in WHERE and JOIN clauses

CREATE OR REPLACE TABLE `project.dataset.events_clustered`
PARTITION BY DATE(event_timestamp)
CLUSTER BY user_id, event_type, country_code
AS
SELECT * FROM `project.dataset.events_raw`;

-- 💡 WHY: Clustering physically co-locates related data
-- BigQuery automatically sorts and groups data by cluster columns
-- Queries filtering on cluster columns scan FAR less data

-- -----------------------------------------------

-- ✅ 2. CLUSTERING BEST PRACTICES
-- Rule: Always partition FIRST, then cluster
-- Max 4 clustering columns — order them by cardinality (high → low)

-- ❌ BAD — clustering on low cardinality column first
CREATE OR REPLACE TABLE `project.dataset.bad_example`
PARTITION BY DATE(event_timestamp)
CLUSTER BY country_code, user_id  -- country_code has low cardinality
AS SELECT * FROM `project.dataset.events_raw`;

-- ✅ GOOD — high cardinality first
CREATE OR REPLACE TABLE `project.dataset.good_example`
PARTITION BY DATE(event_timestamp)
CLUSTER BY user_id, country_code  -- user_id has high cardinality
AS SELECT * FROM `project.dataset.events_raw`;

-- -----------------------------------------------

-- ✅ 3. CHECK IF CLUSTERING IS BEING USED
-- Use EXPLAIN to verify cluster pruning

-- ❌ BAD — not using cluster column in filter
SELECT *
FROM `project.dataset.events_clustered`
WHERE DATE(event_timestamp) = '2024-01-01'
AND event_name = 'purchase';  -- event_name is NOT a cluster column

-- ✅ GOOD — using cluster column in filter
SELECT *
FROM `project.dataset.events_clustered`
WHERE DATE(event_timestamp) = '2024-01-01'
AND event_type = 'purchase';  -- event_type IS a cluster column

-- -----------------------------------------------

-- ✅ 4. AUTOMATIC RECLUSTERING
-- BigQuery automatically reclusters in the background — no manual work
-- But you can check clustering status:

SELECT
  table_name,
  clustering_ordinal_position,
  column_name
FROM `project.dataset.INFORMATION_SCHEMA.COLUMNS`
WHERE clustering_ordinal_position IS NOT NULL
ORDER BY table_name, clustering_ordinal_position;

-- -----------------------------------------------

-- ✅ 5. PARTITION + CLUSTER PERFORMANCE COMPARISON
-- Always benchmark before and after

-- Step 1: Run query WITHOUT clustering — note bytes processed
SELECT
  user_id,
  COUNT(*) AS event_count
FROM `project.dataset.events_raw`
WHERE DATE(event_timestamp) = '2024-01-01'
AND event_type = 'purchase'
GROUP BY user_id;

-- Step 2: Run SAME query on clustered table — compare bytes processed
SELECT
  user_id,
  COUNT(*) AS event_count
FROM `project.dataset.events_clustered`
WHERE DATE(event_timestamp) = '2024-01-01'
AND event_type = 'purchase'
GROUP BY user_id;

-- 💡 Expected result: 40-80% reduction in bytes processed
-- = direct cost saving on every query