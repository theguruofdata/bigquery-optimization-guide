-- ============================================
-- BigQuery Cost Reduction Techniques
-- Author: Gurushree MS | github.com/theguruofdata
-- ============================================

-- ✅ 1. AUDIT YOUR MOST EXPENSIVE QUERIES FIRST
-- Always start cost optimization by finding the biggest offenders

SELECT
  job_id,
  user_email,
  query,
  total_bytes_processed / POW(1024, 4) AS tb_processed,
  ROUND(total_bytes_processed / POW(1024, 4) * 6.25, 2) AS estimated_cost_usd,
  creation_time
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE DATE(creation_time) = CURRENT_DATE()
AND job_type = 'QUERY'
AND state = 'DONE'
ORDER BY total_bytes_processed DESC
LIMIT 20;

-- 💡 Fix the top 5 most expensive queries first
-- 80% of cost savings come from 20% of queries

-- -----------------------------------------------

-- ✅ 2. SET COST CONTROLS — ALWAYS
-- Never let a rogue query scan your entire data lake

-- Set maximum bytes billed per query (500GB limit)
-- Add this to your BigQuery client config:
/*
  maximum_bytes_billed = 500 * 1024 * 1024 * 1024  -- 500GB
*/

-- For Dataform/dbt — add query labels for cost tracking
SELECT
  label.key,
  label.value,
  SUM(total_bytes_processed) / POW(1024, 4) AS tb_processed,
  ROUND(SUM(total_bytes_processed) / POW(1024, 4) * 6.25, 2) AS total_cost_usd
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT,
UNNEST(labels) AS label
WHERE DATE(creation_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
AND label.key = 'team'
GROUP BY 1, 2
ORDER BY total_cost_usd DESC;

-- -----------------------------------------------

-- ✅ 3. USE SLOTS WISELY — FLAT RATE VS ON DEMAND
-- Monitor slot utilization to decide pricing model

SELECT
  TIMESTAMP_TRUNC(period_start, HOUR) AS hour,
  SUM(period_slot_ms) / 1000 AS slot_seconds,
  SUM(period_slot_ms) / (1000 * 3600) AS slot_hours
FROM `region-us`.INFORMATION_SCHEMA.JOBS_TIMELINE_BY_PROJECT
WHERE DATE(period_start) >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
GROUP BY 1
ORDER BY 1 DESC;

-- 💡 If slot_hours > 400/month consistently → flat rate is cheaper
-- If spiky/unpredictable → on-demand pricing wins

-- -----------------------------------------------

-- ✅ 4. PARTITION EXPIRATION — AUTO DELETE OLD DATA
-- Don't pay for data you no longer need

ALTER TABLE `project.dataset.events`
SET OPTIONS (
  partition_expiration_days = 90  -- auto delete partitions older than 90 days
);

-- 💡 For raw/landing tables — set aggressive expiration (30-90 days)
-- For curated/mart tables — set longer or no expiration

-- -----------------------------------------------

-- ✅ 5. TABLE EXPIRATION — AUTO DELETE TEMP TABLES
-- Temporary and staging tables are often forgotten

CREATE OR REPLACE TABLE `project.dataset.temp_analysis`
OPTIONS (
  expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
)
AS
SELECT * FROM `project.dataset.events`
WHERE DATE(event_timestamp) = CURRENT_DATE();

-- 💡 Always set expiration on temp tables
-- Forgotten temp tables are one of the biggest hidden costs

-- -----------------------------------------------

-- ✅ 6. COST PER TEAM DASHBOARD QUERY
-- Track which team is spending what every month

SELECT
  label.value AS team_name,
  DATE_TRUNC(DATE(creation_time), MONTH) AS month,
  COUNT(*) AS query_count,
  SUM(total_bytes_processed) / POW(1024, 4) AS tb_processed,
  ROUND(SUM(total_bytes_processed) / POW(1024, 4) * 6.25, 2) AS total_cost_usd
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT,
UNNEST(labels) AS label
WHERE label.key = 'team'
AND DATE(creation_time) >= DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY)
GROUP BY 1, 2
ORDER BY month DESC, total_cost_usd DESC;

-- 💡 Share this dashboard with team leads monthly
-- Cost visibility alone reduces spend 15-20%

-- -----------------------------------------------

-- ✅ 7. COST REDUCTION QUICK WINS CHECKLIST
/*
  ✅ SELECT only needed columns         → up to 90% scan reduction
  ✅ Partition + require_partition_filter → prevents full table scans
  ✅ Cluster on filter columns           → 40-80% scan reduction
  ✅ Materialized views for repeated agg → eliminates redundant scans
  ✅ Set partition expiration            → reduces storage costs
  ✅ Set temp table expiration           → eliminates forgotten tables
  ✅ Label all queries by team/project   → enables cost accountability
  ✅ APPROX functions at scale           → 10x cheaper than exact
  ✅ Audit top 20 queries weekly         → catch regressions early
*/