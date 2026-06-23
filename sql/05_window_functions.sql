-- ============================================
-- BigQuery Advanced Window Functions
-- Author: Gurushree MS | github.com/theguruofdata
-- ============================================

-- ✅ 1. ROW_NUMBER — DEDUPLICATE RECORDS
-- Most common real-world use case for Data Engineers

-- ❌ BAD — slow subquery approach
SELECT *
FROM `project.dataset.events`
WHERE event_id IN (
  SELECT MIN(event_id)
  FROM `project.dataset.events`
  GROUP BY user_id, event_type, DATE(event_timestamp)
);

-- ✅ GOOD — window function deduplication
WITH deduplicated AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY user_id, event_type, DATE(event_timestamp)
      ORDER BY event_timestamp DESC
    ) AS rn
  FROM `project.dataset.events`
)
SELECT * EXCEPT(rn)
FROM deduplicated
WHERE rn = 1;

-- 💡 This pattern is used in almost every production pipeline
-- Handles late-arriving data by keeping the latest record

-- -----------------------------------------------

-- ✅ 2. LAG / LEAD — SESSION ANALYSIS
-- Calculate time between events per user

SELECT
  user_id,
  event_type,
  event_timestamp,
  LAG(event_timestamp) OVER (
    PARTITION BY user_id
    ORDER BY event_timestamp
  ) AS previous_event_time,
  LEAD(event_timestamp) OVER (
    PARTITION BY user_id
    ORDER BY event_timestamp
  ) AS next_event_time,
  TIMESTAMP_DIFF(
    event_timestamp,
    LAG(event_timestamp) OVER (
      PARTITION BY user_id
      ORDER BY event_timestamp
    ),
    SECOND
  ) AS seconds_since_last_event
FROM `project.dataset.events`
WHERE DATE(event_timestamp) = CURRENT_DATE();

-- 💡 Use this for:
-- → Funnel analysis (time between steps)
-- → Session detection (gap > 30 mins = new session)
-- → Churn prediction (long gaps = disengaged user)

-- -----------------------------------------------

-- ✅ 3. RUNNING TOTALS & MOVING AVERAGES
-- Essential for time series and financial data

SELECT
  DATE(event_timestamp) AS event_date,
  event_type,
  COUNT(*) AS daily_count,

  -- Running total
  SUM(COUNT(*)) OVER (
    PARTITION BY event_type
    ORDER BY DATE(event_timestamp)
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  ) AS running_total,

  -- 7-day moving average
  AVG(COUNT(*)) OVER (
    PARTITION BY event_type
    ORDER BY DATE(event_timestamp)
    ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
  ) AS moving_avg_7d,

  -- Month to date total
  SUM(COUNT(*)) OVER (
    PARTITION BY event_type, DATE_TRUNC(DATE(event_timestamp), MONTH)
    ORDER BY DATE(event_timestamp)
    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  ) AS month_to_date_total

FROM `project.dataset.events`
GROUP BY 1, 2
ORDER BY 1 DESC, 2;

-- -----------------------------------------------

-- ✅ 4. PERCENTILE & RANKING — PERFORMANCE ANALYSIS
-- Rank users, products, or regions by performance

SELECT
  user_id,
  country_code,
  total_revenue,

  -- Rank within country
  RANK() OVER (
    PARTITION BY country_code
    ORDER BY total_revenue DESC
  ) AS rank_in_country,

  -- Global percentile
  PERCENT_RANK() OVER (
    ORDER BY total_revenue
  ) AS global_percentile,

  -- Bucket into quartiles
  NTILE(4) OVER (
    ORDER BY total_revenue DESC
  ) AS revenue_quartile

FROM (
  SELECT
    user_id,
    country_code,
    SUM(revenue) AS total_revenue
  FROM `project.dataset.transactions`
  WHERE DATE(transaction_date) >= DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY)
  GROUP BY 1, 2
);

-- 💡 revenue_quartile = 1 → top 25% customers
-- Use for customer segmentation, tiering, targeting

-- -----------------------------------------------

-- ✅ 5. FIRST / LAST VALUE — CUSTOMER JOURNEY ANALYSIS
-- Track first and most recent interaction per user

SELECT
  user_id,
  event_type,
  event_timestamp,

  -- First event ever for this user
  FIRST_VALUE(event_type) OVER (
    PARTITION BY user_id
    ORDER BY event_timestamp
    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
  ) AS first_ever_event,

  -- Most recent event for this user
  LAST_VALUE(event_type) OVER (
    PARTITION BY user_id
    ORDER BY event_timestamp
    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
  ) AS last_ever_event,

  -- First event this month
  FIRST_VALUE(event_type) OVER (
    PARTITION BY user_id, DATE_TRUNC(DATE(event_timestamp), MONTH)
    ORDER BY event_timestamp
    ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
  ) AS first_event_this_month

FROM `project.dataset.events`;

-- 💡 Use for:
-- → Attribution analysis (first touch vs last touch)
-- → Onboarding funnel (what did users do first?)
-- → Retention analysis (what was last action before churn?)

-- -----------------------------------------------

-- ✅ 6. WINDOW FUNCTIONS QUICK REFERENCE
/*
  ROW_NUMBER()     → Deduplicate, assign unique row numbers
  RANK()           → Ranking with gaps (1,1,3)
  DENSE_RANK()     → Ranking without gaps (1,1,2)
  NTILE(n)         → Split into n equal buckets
  LAG(col, n)      → Access n rows behind current row
  LEAD(col, n)     → Access n rows ahead of current row
  FIRST_VALUE()    → First value in window frame
  LAST_VALUE()     → Last value in window frame
  SUM() OVER()     → Running total
  AVG() OVER()     → Moving average
  PERCENT_RANK()   → Relative rank as 0-1 percentile

  FRAME CLAUSES:
  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW  → running total
  ROWS BETWEEN 6 PRECEDING AND CURRENT ROW          → 7-day window
  ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING → full partition
*/