# Data Engineering Best Practices 🏆
## BigQuery + Airflow + Dataproc

A production-tested cheat sheet built from real-world experience
handling 200B+ records on GCP.

---

## 📦 BigQuery Best Practices

### 1. Always Partition + Cluster Together
Partitioning alone is not enough. Always combine both for maximum performance.

```sql
-- ✅ ALWAYS do this for any table > 1GB
CREATE OR REPLACE TABLE `project.dataset.events`
PARTITION BY DATE(event_timestamp)       -- partition first
CLUSTER BY user_id, event_type           -- then cluster
OPTIONS (
  require_partition_filter = TRUE        -- prevent accidental full scans
)
AS SELECT * FROM `project.dataset.events_raw`;
```

**Rule of thumb:**
- Partition on → date/time columns (how you filter by time)
- Cluster on → columns you filter/join on most (user_id, country, type)
- Always add `require_partition_filter = TRUE` on tables > 10GB

---

### 2. Never Use SELECT * in Production
BigQuery charges by bytes scanned — SELECT * is the #1 cost killer.

```sql
-- ❌ BAD — scans every column, every row
SELECT * FROM `project.dataset.events`;

-- ✅ GOOD — scans only what you need
SELECT
  user_id,
  event_type,
  event_timestamp
FROM `project.dataset.events`
WHERE DATE(event_timestamp) = CURRENT_DATE();
```

**Impact:** On a 1TB table with 50 columns, selecting 3 columns
reduces scan cost by ~94%.

---

### 3. Filter Early, Join Late
Always reduce data volume before joining tables.

```sql
-- ❌ BAD — joins full tables, filters after
SELECT e.user_id, u.country_code
FROM `project.dataset.events` e
JOIN `project.dataset.users` u ON e.user_id = u.user_id
WHERE DATE(e.event_timestamp) = '2024-01-01';

-- ✅ GOOD — filter inside CTEs before joining
WITH daily_events AS (
  SELECT user_id, event_type
  FROM `project.dataset.events`
  WHERE DATE(event_timestamp) = '2024-01-01'  -- filter first
),
active_users AS (
  SELECT user_id, country_code
  FROM `project.dataset.users`
  WHERE is_active = TRUE                       -- filter first
)
SELECT e.user_id, u.country_code
FROM daily_events e
JOIN active_users u ON e.user_id = u.user_id; -- join smaller tables
```

---

### 4. Use Approximate Functions at Scale
For analytics on billions of rows, exact counts are expensive and unnecessary.

```sql
-- ❌ BAD — exact, expensive at scale
SELECT COUNT(DISTINCT user_id) FROM `project.dataset.events`;

-- ✅ GOOD — ~1% error margin, 10x cheaper
SELECT APPROX_COUNT_DISTINCT(user_id) FROM `project.dataset.events`;

-- Other approximate functions
SELECT
  APPROX_QUANTILES(revenue, 100)[OFFSET(50)]  AS median_revenue,
  APPROX_TOP_COUNT(country_code, 10)          AS top_countries
FROM `project.dataset.transactions`;
```

---

### 5. Use Materialized Views for Repeated Aggregations
If the same aggregation query runs multiple times a day — materialize it.

```sql
-- Create once — BigQuery auto-refreshes it
CREATE MATERIALIZED VIEW `project.dataset.daily_revenue`
PARTITION BY transaction_date
AS
SELECT
  DATE(transaction_timestamp)   AS transaction_date,
  country_code,
  SUM(revenue)                  AS total_revenue,
  COUNT(DISTINCT user_id)       AS unique_customers
FROM `project.dataset.transactions`
GROUP BY 1, 2;

-- All downstream queries automatically use this
-- Zero code change needed in existing queries
```

---

### 6. Label Every Query for Cost Tracking
Without labels, you can't tell which team/pipeline is burning money.

```sql
-- Add labels to all production queries
SELECT /*+ LABEL('team=data-eng,pipeline=customer-etl,env=prod') */
  user_id,
  COUNT(*) AS event_count
FROM `project.dataset.events`
GROUP BY user_id;
```

---

### 7. BigQuery Quick Reference

| Situation | Best Practice |
|---|---|
| Table > 1GB | Always partition + cluster |
| Table > 10GB | Add `require_partition_filter = TRUE` |
| COUNT DISTINCT at scale | Use `APPROX_COUNT_DISTINCT` |
| Same query runs 10x/day | Use Materialized View |
| Joining large tables | Filter in CTEs first |
| Temp/staging tables | Always set expiration |
| Production queries | Always add query labels |
| Schema changes | Use `ALTER TABLE` not recreate |

---

## 🔄 Airflow Best Practices

### 1. Always Use TaskFlow API (Modern Airflow)
The modern way to write DAGs — cleaner, more readable, less boilerplate.

```python
from airflow.decorators import dag, task
from datetime import datetime

# ✅ GOOD — TaskFlow API (Airflow 2.0+)
@dag(
    schedule_interval='0 6 * * *',    # Run daily at 6 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,                     # ALWAYS set this to False
    tags=['data-engineering', 'bigquery'],
    default_args={
        'retries': 3,                  # Always set retries
        'retry_delay': 300,            # 5 min between retries
        'email_on_failure': True,
    }
)
def customer_pipeline():

    @task()
    def ingest_bronze():
        # Ingest raw data to GCS/BigQuery
        return "bronze_complete"

    @task()
    def clean_silver(bronze_status: str):
        # Clean and deduplicate
        return "silver_complete"

    @task()
    def build_gold(silver_status: str):
        # Build business aggregations
        return "gold_complete"

    # Define dependencies clearly
    bronze = ingest_bronze()
    silver = clean_silver(bronze)
    build_gold(silver)

dag = customer_pipeline()
```

---

### 2. Never Hard-Code — Always Use Variables and Connections

```python
from airflow.models import Variable
from airflow.hooks.base import BaseHook

# ❌ BAD — hard-coded credentials and config
PROJECT_ID = "my-project-123"
DATASET = "production"
BQ_CONN = "my-secret-key"

# ✅ GOOD — use Airflow Variables and Connections
PROJECT_ID = Variable.get("gcp_project_id")
DATASET    = Variable.get("bq_dataset", default_var="staging")
conn       = BaseHook.get_connection("bigquery_default")

# Why: Variables can be changed without redeploying DAGs
# Connections store credentials securely in Airflow's encrypted store
```

---

### 3. Set SLAs and Alerts on Every Production DAG

```python
from datetime import timedelta
from airflow.models import DAG

# ✅ Always set SLA — get alerted if pipeline runs too long
dag = DAG(
    dag_id='customer_pipeline',
    sla_miss_callback=notify_sla_miss,   # custom alert function
    default_args={
        'sla': timedelta(hours=2),        # must finish within 2 hours
        'retries': 3,
        'retry_delay': timedelta(minutes=5),
        'on_failure_callback': notify_failure,
        'on_success_callback': notify_success,
    }
)
```

---

### 4. Use Sensors Wisely — Always Set Timeout

```python
from airflow.sensors.gcs import GCSObjectExistenceSensor

# ❌ BAD — no timeout, sensor runs forever if file never arrives
wait_for_file = GCSObjectExistenceSensor(
    task_id='wait_for_file',
    bucket='my-bucket',
    object='data/{{ ds }}/file.csv',
)

# ✅ GOOD — always set timeout and mode
wait_for_file = GCSObjectExistenceSensor(
    task_id='wait_for_file',
    bucket='my-bucket',
    object='data/{{ ds }}/file.csv',
    timeout=3600,           # fail after 1 hour
    poke_interval=300,      # check every 5 minutes
    mode='reschedule',      # release worker slot while waiting
                            # 'reschedule' vs 'poke': always use reschedule
                            # poke holds a worker slot the entire time!
)
```

---

### 5. Idempotent Tasks — Always Design for Re-runs

```python
# ✅ Every task must be safe to run multiple times
# Use CREATE OR REPLACE, not INSERT

from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

load_to_bq = BigQueryInsertJobOperator(
    task_id='load_to_bigquery',
    configuration={
        "query": {
            "query": """
                -- CREATE OR REPLACE = idempotent, safe to rerun
                CREATE OR REPLACE TABLE `project.silver.customers`
                PARTITION BY DATE(updated_at)
                AS
                SELECT * FROM `project.bronze.customer_raw`
                WHERE DATE(ingestion_timestamp) = '{{ ds }}'
            """,
            "useLegacySql": False,
            "writeDisposition": "WRITE_TRUNCATE",  -- overwrite, don't append
        }
    }
)
```

---

### 6. Airflow Quick Reference

| Situation | Best Practice |
|---|---|
| New DAG | Always set `catchup=False` |
| Production DAG | Always set `retries` + `retry_delay` |
| Config values | Use Airflow Variables, never hard-code |
| Credentials | Use Airflow Connections |
| Waiting for files | Use Sensors with `mode='reschedule'` |
| Long-running tasks | Set SLA + timeout |
| Every task | Design for idempotency |
| DAG dependencies | Use `TriggerDagRunOperator` or datasets |

---

## ⚡ Dataproc (PySpark) Best Practices

### 1. Always Use Ephemeral Clusters
Never keep a Dataproc cluster running 24/7 — create it, use it, delete it.

```python
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocSubmitJobOperator,
    DataprocDeleteClusterOperator,
)

# ✅ GOOD — ephemeral cluster pattern
create_cluster = DataprocCreateClusterOperator(
    task_id='create_cluster',
    cluster_name='etl-cluster-{{ ds_nodash }}',  # unique name per run
    project_id=PROJECT_ID,
    region='us-central1',
    cluster_config={
        'master_config': {'num_instances': 1, 'machine_type_uri': 'n1-standard-4'},
        'worker_config': {'num_instances': 4, 'machine_type_uri': 'n1-standard-4'},
        'secondary_worker_config': {
            'num_instances': 8,
            'is_preemptible': True,         # use preemptible workers = 80% cheaper
        }
    }
)

submit_job = DataprocSubmitJobOperator(...)

# ALWAYS delete after job completes
delete_cluster = DataprocDeleteClusterOperator(
    task_id='delete_cluster',
    cluster_name='etl-cluster-{{ ds_nodash }}',
    trigger_rule='all_done',             # delete even if job fails!
)

create_cluster >> submit_job >> delete_cluster
```

**Cost impact:** A cluster running 24/7 costs ~$500-2000/month.
Ephemeral clusters for 2-hour jobs = ~$5-20/day. 💰

---

### 2. Optimize PySpark for BigQuery

```python
from pyspark.sql import SparkSession

# ✅ Always configure Spark session for BigQuery properly
spark = SparkSession.builder \
    .appName("CustomerETL") \
    .config("spark.sql.shuffle.partitions", "200") \
    .config("viewsEnabled", "true") \
    .config("materializationDataset", "spark_temp") \
    .getOrCreate()

# ✅ Read from BigQuery efficiently
df = spark.read.format("bigquery") \
    .option("table", "project.bronze.customer_raw") \
    .option("filter", "DATE(ingestion_timestamp) = '2024-01-01'") \
    .load()

# ✅ Repartition before heavy transformations
df = df.repartition(200, "customer_id")  # partition on join key

# ✅ Cache if reusing the same dataframe multiple times
df.cache()

# ✅ Write back to BigQuery
df.write.format("bigquery") \
    .option("table", "project.silver.customers") \
    .option("writeDisposition", "WRITE_TRUNCATE") \
    .option("partitionField", "updated_at") \
    .option("clusteredFields", "country_code,customer_segment") \
    .save()
```

---

### 3. Avoid These Common PySpark Mistakes

```python
# ❌ BAD — collect() pulls ALL data to driver — crashes on large datasets
all_records = df.collect()

# ✅ GOOD — keep data distributed, only collect small results
summary = df.groupBy("country_code").count().collect()  # small result = ok

# ❌ BAD — UDFs are slow — avoid if SQL function exists
from pyspark.sql.functions import udf
clean_email = udf(lambda x: x.lower().strip())

# ✅ GOOD — use native Spark functions — 10x faster
from pyspark.sql.functions import lower, trim
df = df.withColumn("email", lower(trim(df.email)))

# ❌ BAD — joining without broadcast on small table
df_large.join(df_small, "user_id")

# ✅ GOOD — broadcast small tables for faster joins
from pyspark.sql.functions import broadcast
df_large.join(broadcast(df_small), "user_id")
```
# ✅ BEST - If you have DML, run DML directly, so your tranformations are all pushed directly to bigquery instead of spark. - saves time and cost.

---

### 4. Dataproc Quick Reference

| Situation | Best Practice |
|---|---|
| Cluster lifecycle | Always use ephemeral clusters |
| Cost reduction | Use preemptible workers for non-critical jobs |
| Large shuffles | Set `spark.sql.shuffle.partitions` appropriately |
| Reusing DataFrames | Use `.cache()` or `.persist()` |
| Small table joins | Always use `broadcast()` |
| Writing to BigQuery | Always set `partitionField` + `clusteredFields` |
| Data collection | Never use `.collect()` on large DataFrames |
| Python functions | Prefer native Spark functions over UDFs |

---

## 🔗 How Everything Works Together

```
                    PRODUCTION PIPELINE FLOW
┌─────────────────────────────────────────────────────────┐
│                                                         │
│  AIRFLOW DAG (Orchestrator)                             │
│  ┌─────────────────────────────────────────────────┐   │
│  │                                                 │   │
│  │  1. GCS Sensor          (wait for source file)  │   │
│  │       ↓                                         │   │
│  │  2. Create Dataproc     (spin up cluster)       │   │
│  │       ↓                                         │   │
│  │  3. Submit PySpark Job  (Bronze → Silver)       │   │
│  │       ↓                                         │   │
│  │  4. Delete Dataproc     (save cost)             │   │
│  │       ↓                                         │   │
│  │  5. BigQuery SQL        (Silver → Gold)         │   │
│  │       ↓                                         │   │
│  │  6. Data Quality Check  (validate output)       │   │
│  │       ↓                                         │   │
│  │  7. Notify Success/Fail (email/slack alert)     │   │
│  │                                                 │   │
│  └─────────────────────────────────────────────────┘   │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

---

## 📋 Master Checklist — Before Every Production Deployment

### BigQuery
- [ ] Table is partitioned + clustered
- [ ] `require_partition_filter = TRUE` on large tables
- [ ] No `SELECT *` in production queries
- [ ] Temp tables have expiration set
- [ ] Queries are labeled with team/pipeline

### Airflow
- [ ] `catchup=False` is set
- [ ] Retries + retry_delay configured
- [ ] SLA is set on critical DAGs
- [ ] No hard-coded credentials or config
- [ ] All tasks are idempotent
- [ ] Sensors use `mode='reschedule'`

### Dataproc
- [ ] Using ephemeral clusters (not persistent)
- [ ] Preemptible workers enabled for cost savings
- [ ] No `.collect()` on large DataFrames
- [ ] Small tables use `broadcast()` joins
- [ ] Native Spark functions used instead of UDFs
- [ ] Output written with partition + cluster config

---

## 👤 Author
**Gurushree MS** — Senior Data Engineer
🔗 [LinkedIn](https://linkedin.com/in/gurushree)
💻 [GitHub](https://github.com/theguruofdata)