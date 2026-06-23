-- ============================================
-- BigQuery Query Optimization Best Practices
-- Author: Gurushree MS | github.com/theguruofdata
-- ============================================

-- ✅ 1. AVOID SELECT * — ALWAYS SELECT ONLY NEEDED COLUMNS
-- BigQuery charges by bytes scanned — SELECT * is expensive

-- ❌ BAD — scans entire table
SELECT *
FROM `project.dataset.events`;

-- ✅ GOOD — scans only needed columns
SELECT
  user_id,
  event_type,
  event_timestamp
FROM `project.dataset.events`;

-- 💡 On a 1TB table, SELECT * costs ~$5 per query
-- Selecting 3 of 50 columns = $0.30 — 94% savings

-- -----------------------------------------------

-- ✅ 2. FILTER EARLY — PUSH WHERE CLAUSES DOWN
-- Always filter as early as possible in CTEs and subqueries

-- ❌ BAD — joins first, filters later
SELECT
  e.user_id,
  u.country_code,
  COUNT(*) AS event_count
FROM `project.dataset.events` e
JOIN `project.dataset.users` u ON e.user_id = u.user_id
WHERE DATE(e.event_timestamp) = '2024-01-01'
AND e.event_type = 'purchase';

-- ✅ GOOD — filter inside CTE before joining
WITH filtered_events AS (
  SELECT user_id, event_type
  FROM `project.dataset.events`
  WHERE DATE(event_timestamp) = '2024-01-01'
  AND event_type = 'purchase'
),
filtered_users AS (
  SELECT user_id, country_code
  FROM `project.dataset.users`
  WHERE country_code IN ('US', 'UK', 'AU')
)
SELECT
  e.user_id,
  u.country_code,
  COUNT(*) AS event_count
FROM filtered_events e
JOIN filtered_users u ON e.user_id = u.user_id
GROUP BY e.user_id, u.country_code;

-- -----------------------------------------------

-- ✅ 3. USE APPROXIMATE FUNCTIONS FOR LARGE SCALE ANALYTICS
-- Exact COUNT DISTINCT is expensive at scale

-- ❌ BAD — exact count, very expensive on billions of rows
SELECT COUNT(DISTINCT user_id) AS unique_users
FROM `project.dataset.events`;

-- ✅ GOOD — approx count, 1-2% error margin, 10x cheaper
SELECT APPROX_COUNT_DISTINCT(user_id) AS unique_users
FROM `project.dataset.events`;

-- -----------------------------------------------

-- ✅ 4. AVOID SELF JOINS — USE WINDOW FUNCTIONS INSTEAD

-- ❌ BAD — self join to get previous event
SELECT
  a.user_id,
  a.event_timestamp AS current_event,
  b.event_timestamp AS previous_event
FROM `project.dataset.events` a
JOIN `project.dataset.events` b
  ON a.user_id = b.user_id
  AND b.event_timestamp < a.event_timestamp;

-- ✅ GOOD — window function, single table scan
SELECT
  user_id,
  event_timestamp AS current_event,
  LAG(event_timestamp) OVER (
    PARTITION BY user_id
    ORDER BY event_timestamp
  ) AS previous_event
FROM `project.dataset.events`;

-- -----------------------------------------------

-- ✅ 5. USE MATERIALIZED VIEWS FOR REPEATED AGGREGATIONS
-- If the same aggregation runs 100x/day — materialize it

CREATE MATERIALIZED VIEW `project.dataset.daily_event_counts`
PARTITION BY event_date
AS
SELECT
  DATE(event_timestamp) AS event_date,
  event_type,
  country_code,
  COUNT(*) AS event_count,
  APPROX_COUNT_DISTINCT(user_id) AS unique_users
FROM `project.dataset.events`
GROUP BY 1, 2, 3;

-- 💡 BigQuery auto-refreshes materialized views
-- Downstream queries automatically use them — zero code change needed

-- -----------------------------------------------

-- ✅ 6. ANTI-PATTERNS QUICK REFERENCE
/*
  ❌ SELECT *                    → ✅ SELECT only needed columns
  ❌ COUNT(DISTINCT x) at scale  → ✅ APPROX_COUNT_DISTINCT(x)
  ❌ Self joins                  → ✅ Window functions
  ❌ Filter after join           → ✅ Filter inside CTEs before join
  ❌ Non-partitioned large tables → ✅ Always partition + cluster
  ❌ UNION ALL without filter    → ✅ Filter each leg before UNION
  ❌ Repeated aggregations       → ✅ Materialized views
  ❌ Implicit type casting       → ✅ Explicit CAST() always
*/