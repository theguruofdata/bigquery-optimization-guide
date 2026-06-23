# BigQuery Data Architecture Guide 🏗️

A practical guide to modern data architecture patterns used in 
production GCP environments — built from real-world experience 
handling 200B+ records.

---

## 🏅 Medallion Architecture on GCP

The Medallion Architecture organizes data into three progressive 
layers — each layer adds more structure, quality, and business value.

```
                        GCP DATA PLATFORM
┌─────────────────────────────────────────────────────────────┐
│                                                             │
│   SOURCE          BRONZE            SILVER          GOLD   │
│   SYSTEMS         LAYER             LAYER           LAYER  │
│                                                             │
│  ┌────────┐    ┌──────────┐    ┌──────────┐    ┌────────┐  │
│  │ CRM    │───▶│   GCS    │───▶│ Dataproc │───▶│  BQ    │  │
│  │ ERP    │    │  (Raw)   │    │(Cleansed)│    │ (Marts)│  │
│  │ APIs   │    │          │    │          │    │        │  │
│  │ Files  │───▶│ BigQuery │───▶│Dataform  │───▶│  dbt   │  │
│  └────────┘    │(Landing) │    │(Refined) │    │(Serving│  │
│                └──────────┘    └──────────┘    └────────┘  │
│                                                             │
│                    ORCHESTRATION: AIRFLOW                   │
│                    MONITORING: METADATA PLATFORM            │
│                    QUALITY: DQ FRAMEWORK                    │
└─────────────────────────────────────────────────────────────┘
```

---

## 📦 Layer by Layer Breakdown

### 🥉 Bronze Layer — Raw / Landing
**What it is:** Data lands here exactly as it came from source systems.
No transformations, no cleaning, no business logic.

**Why it matters:** 
- Single source of truth for raw data
- If anything breaks downstream, you can always reprocess from Bronze
- Audit trail for compliance (GDPR, SOC 2)

**Tools used:** Google Cloud Storage (GCS), BigQuery Landing Tables, Informatica IDMC

**Real example:**
```sql
-- Bronze table — raw, no transformations
CREATE OR REPLACE TABLE `project.bronze.customer_raw`
PARTITION BY DATE(ingestion_timestamp)
AS
SELECT
  *,
  CURRENT_TIMESTAMP() AS ingestion_timestamp,  -- when did we receive this?
  'crm_system'        AS source_system,         -- where did it come from?
  'v1'                AS pipeline_version        -- which pipeline version?
FROM EXTERNAL_QUERY("connection", "SELECT * FROM crm.customers");
```

**Key principles:**
- ✅ Never delete raw data
- ✅ Always add ingestion metadata (timestamp, source, version)
- ✅ Set partition expiration (30-90 days for cost control)
- ❌ Never apply business logic here

---

### 🥈 Silver Layer — Cleansed / Refined
**What it is:** Raw data cleaned, validated, deduplicated, and joined.
Still fairly close to source structure but trustworthy.

**Why it matters:**
- Removes duplicates (late-arriving data, reprocessing)
- Validates data quality (nulls, types, ranges)
- Standardizes formats (dates, phone numbers, currencies)
- Joins related entities (orders + customers + products)

**Tools used:** Dataproc (PySpark), Dataform (SQLX), dbt

**Real example:**
```sql
-- Silver table — cleansed and deduplicated
CREATE OR REPLACE TABLE `project.silver.customers`
PARTITION BY DATE(updated_at)
CLUSTER BY country_code, customer_segment
AS
WITH deduplicated AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY customer_id
      ORDER BY ingestion_timestamp DESC
    ) AS rn
  FROM `project.bronze.customer_raw`
  WHERE ingestion_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 DAY)
),
cleaned AS (
  SELECT
    customer_id,
    TRIM(UPPER(first_name))                    AS first_name,
    TRIM(UPPER(last_name))                     AS last_name,
    LOWER(email)                               AS email,
    REGEXP_REPLACE(phone, r'[^0-9]', '')       AS phone_normalized,
    DATE(created_at)                           AS created_date,
    COALESCE(country_code, 'UNKNOWN')          AS country_code,
    COALESCE(customer_segment, 'UNASSIGNED')   AS customer_segment,
    updated_at
  FROM deduplicated
  WHERE rn = 1                                 -- keep latest record only
  AND customer_id IS NOT NULL                  -- drop records with no ID
  AND email LIKE '%@%.%'                       -- basic email validation
)
SELECT * FROM cleaned;
```

**Key principles:**
- ✅ Deduplicate using ROW_NUMBER()
- ✅ Standardize formats (UPPER, LOWER, TRIM)
- ✅ Handle NULLs with COALESCE
- ✅ Validate data before passing downstream
- ❌ No business aggregations yet

---

### 🥇 Gold Layer — Curated / Business Marts
**What it is:** Business-ready aggregations, KPIs, and dimensional models.
This is what analysts, dashboards, and ML models consume.

**Why it matters:**
- Single source of truth for business metrics
- Pre-aggregated for fast query performance
- Organized by business domain (Sales, Marketing, Finance)
- Powers dashboards, reports, and ML features

**Tools used:** BigQuery, dbt, Dataform

**Real example:**
```sql
-- Gold table — business-ready customer KPIs
CREATE OR REPLACE TABLE `project.gold.customer_360`
PARTITION BY DATE(last_activity_date)
CLUSTER BY country_code, customer_segment
AS
SELECT
  c.customer_id,
  c.first_name,
  c.last_name,
  c.country_code,
  c.customer_segment,
  c.created_date,

  -- Transaction KPIs
  COUNT(DISTINCT t.transaction_id)          AS total_transactions,
  SUM(t.revenue)                            AS total_revenue,
  AVG(t.revenue)                            AS avg_transaction_value,
  MAX(t.transaction_date)                   AS last_purchase_date,
  DATE_DIFF(CURRENT_DATE(),
    MAX(t.transaction_date), DAY)           AS days_since_last_purchase,

  -- Engagement KPIs
  COUNT(DISTINCT e.event_id)                AS total_events,
  MAX(e.event_timestamp)                    AS last_activity_timestamp,
  DATE(MAX(e.event_timestamp))              AS last_activity_date,

  -- Calculated segments
  CASE
    WHEN DATE_DIFF(CURRENT_DATE(),
      MAX(t.transaction_date), DAY) <= 30   THEN 'Active'
    WHEN DATE_DIFF(CURRENT_DATE(),
      MAX(t.transaction_date), DAY) <= 90   THEN 'At Risk'
    ELSE                                         'Churned'
  END                                       AS churn_segment

FROM `project.silver.customers` c
LEFT JOIN `project.silver.transactions` t ON c.customer_id = t.customer_id
LEFT JOIN `project.silver.events` e ON c.customer_id = e.user_id
GROUP BY 1, 2, 3, 4, 5, 6;
```

**Key principles:**
- ✅ Pre-aggregate for performance
- ✅ Organize by business domain
- ✅ Add calculated KPIs and segments
- ✅ Cluster on most-used filter columns
- ❌ Never expose raw/sensitive fields

---

## 🔄 Orchestration — Apache Airflow

**What it is:** The conductor of your entire pipeline.
Airflow decides *when* pipelines run, *in what order*, and 
*what to do if something fails.*

```
                    AIRFLOW DAG
┌──────────────────────────────────────────────────────┐
│                                                      │
│  ingest_bronze  →  clean_silver  →  build_gold  →   │
│                                                      │
│  notify_success / notify_failure                     │
│                                                      │
│  Retry logic: 3 attempts, 5 min delay                │
│  SLA: must complete by 6 AM daily                    │
└──────────────────────────────────────────────────────┘
```

**Key Airflow concepts:**
| Concept | What It Means |
|---|---|
| **DAG** | Directed Acyclic Graph — your pipeline definition |
| **Task** | A single step in your pipeline |
| **Operator** | The type of task (BigQueryOperator, PythonOperator) |
| **Schedule** | When the DAG runs (cron expression) |
| **Dependency** | Which tasks must finish before others start |
| **XCom** | How tasks pass data to each other |

---

## 🛡️ Data Quality Layer

**What it is:** Automated checks that run after every pipeline step
to catch bad data before it reaches analysts or dashboards.

**Three levels of checks:**

```
LEVEL 1 — Schema Checks      LEVEL 2 — Content Checks    LEVEL 3 — Business Checks
─────────────────────────    ───────────────────────────  ──────────────────────────
✅ Column exists?             ✅ No unexpected NULLs?       ✅ Revenue > 0?
✅ Correct data type?         ✅ No duplicates?             ✅ Row count within range?
✅ No extra columns?          ✅ Values in valid range?     ✅ KPIs match yesterday?
✅ Schema drift detected?     ✅ Referential integrity?     ✅ No sudden drops/spikes?
```

---

## 📊 Architecture Decision Guide

Use this to decide which tool to use for each task:

| Task | Best Tool | Why |
|---|---|---|
| Large scale batch processing | Dataproc (PySpark) | Distributed compute |
| SQL transformations | Dataform / dbt | Version controlled SQL |
| Real-time ingestion | Pub/Sub + Dataflow | Streaming pipeline |
| File ingestion | Informatica IDMC | Enterprise connectors |
| Orchestration | Cloud Composer (Airflow) | Managed, scalable |
| Storage | BigQuery + GCS | Cost-effective at scale |
| Data Quality | Custom DQ Framework | Flexible, metadata-driven |

---

## 🔗 How This Repo Connects to Real Projects

The SQL files in this repo map directly to production patterns:

| File | Architecture Layer | Real Use Case |
|---|---|---|
| `01_partitioning.sql` | Bronze → Silver | Optimize landing tables |
| `02_clustering.sql` | Silver → Gold | Speed up analytical queries |
| `03_query_optimization.sql` | All layers | Cost & performance tuning |
| `04_cost_reduction.sql` | Platform-wide | GCP cost governance |
| `05_window_functions.sql` | Silver → Gold | Deduplication & analytics |

---

## 📚 Further Reading

- [BigQuery Best Practices — Google Official](https://cloud.google.com/bigquery/docs/best-practices-performance-overview)
- [Medallion Architecture — Databricks](https://www.databricks.com/glossary/medallion-architecture)
- [dbt Best Practices](https://docs.getdbt.com/guides/best-practices)
- [Apache Airflow Concepts](https://airflow.apache.org/docs/apache-airflow/stable/concepts/index.html)