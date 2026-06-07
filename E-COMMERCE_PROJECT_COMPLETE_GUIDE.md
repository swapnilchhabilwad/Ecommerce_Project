# 🛒 E-Commerce Project: Complete End-to-End Guide

## Table of Contents
1. Project Structure & Asset Overview
2. Data Architecture: Bronze → Silver → Gold
3. Schema & Table Details
4. Streaming, Batch & Incremental Ingestion
5. Transformation Logic: Quality, Deduplication, Standardization
6. QA Test Suite: Case Coverage & Purpose
7. Job Pipeline Setup & Orchestration
8. **🚀 HOW TO RUN THE PROJECT & GET FINAL REPORT**
9. Testing and Validation: Step-by-Step Instructions
10. Monitoring, Observability & Logging
11. Troubleshooting & Best Practices
12. Extending & Maintaining

---

## 1. Project Structure & Asset Overview
```
/Workspace/Users/swapnilchhabilwad4@gmail.com/ecommerce_project/
├── E-Commerce Pipeline Code.ipynb        # Lakeflow SDP pipeline definitions
├── E-Commerce QA Suite.ipynb             # Automated quality test notebook
├── QA Test Suite - Comprehensive Data Validation.ipynb  # Large-scale QA
├── E-Commerce Medallion Architecture Sample Data.ipynb  # Sample data gen
├── README.md / QUICKSTART.md             # Documentation
└── Resources (job-config.yml, databricks.yml, .github/workflows)
```

> **Notebook Entry Points:**
- "E-Commerce Pipeline Code": Medallion pipeline definitions
- "E-Commerce QA Suite": End-to-end quality checks

### Current Data Inventory (18 schemas, 90 tables)
**Bronze Layer (6 schemas, 30 tables):**
- `bronze_users` (5 tables: user_raw, user_profiles_raw, user_addresses_raw, user_activity_raw, user_preferences_raw)
- `bronze_orders` (5 tables: orders_raw, order_items_raw, order_status_raw, order_discounts_raw, order_refunds_raw)
- `bronze_products` (5 tables: products_raw, product_categories_raw, product_inventory_raw, product_pricing_raw, product_attributes_raw)
- `bronze_payments` (5 tables: payment_transactions_raw, payment_methods_raw, payment_gateways_raw, payment_fees_raw, payment_refunds_raw)
- `bronze_shipments` (5 tables: shipment_tracking_raw, shipment_events_raw, shipment_carriers_raw, shipment_addresses_raw, shipment_costs_raw)
- `bronze_reviews` (5 tables: reviews_raw, review_ratings_raw, review_votes_raw, review_responses_raw, review_moderation_raw)

**Silver Layer (6 schemas, 30 tables):**
- `silver_users`, `silver_orders`, `silver_products`, `silver_payments`, `silver_shipments`, `silver_reviews`

**Gold Layer (6 schemas, 30 tables):**
- `gold_customer_analytics` (customer_ltv, customer_segments, customer_churn, customer_cohorts, customer_engagement)
- `gold_sales_analytics` (daily_sales, product_performance, revenue_trends, discount_effectiveness, refund_analysis)
- `gold_product_analytics` (product_popularity, category_performance, inventory_turnover, pricing_optimization, product_recommendations)
- `gold_payment_analytics` (payment_trends, payment_success_rates, payment_method_distribution, gateway_performance, fraud_detection)
- `gold_logistics_analytics` (delivery_performance, carrier_efficiency, shipping_cost_analysis, delivery_time_analysis, shipment_volume_trends)
- `gold_feedback_analytics` (review_trends, rating_distribution, product_feedback_summary, customer_satisfaction, review_sentiment)

---

## 2. Data Architecture: Bronze → Silver → Gold
- **Bronze:** Raw data, schema evolution, append-only tables. e.g., `bronze_users.user_raw`
- **Silver:** Cleaned, validated, deduped. e.g., `silver_users.users`
- **Gold:** Analytics, aggregated metrics, dashboards. e.g., `gold_sales_analytics.daily_sales`

### Data Flow
```
Landing Zone (JSON/CSV/Parquet)
    ↓ Auto Loader (Streaming)
Bronze Layer (Raw, Schema Evolution)
    ↓ Data Quality Expectations
Silver Layer (Cleaned, Validated, Deduped)
    ↓ Business Logic Aggregations
Gold Layer (Analytics, KPIs, ML-Ready)
    ↓ QA Validation
Final Report & Alerts
```

---

## 3. Schema & Table Details
### Bronze Schemas (Raw)
- `bronze_users`, `bronze_orders`, `bronze_products`, ...
  * `*_raw`: Each key entity (users, orders, products), plus supporting tables
  * **Current State**: 6 schemas × 5 tables = 30 bronze tables
  * **Sample Size**: ~10 records per table (testing dataset)

### Silver Schemas (Cleaned)
- `silver_users`, `silver_orders`, etc.
  * Quality expectations, null-handling, referential integrity enforced
  * **Current State**: 6 schemas × 5 tables = 30 silver tables
  * **Transformations**: Deduplication, standardization, validation

### Gold Schemas (Analytics/KPIs)
- `gold_sales_analytics`, `gold_customer_analytics`, ...
  * Pre-computed metrics & trends for dashboards and ML
  * **Current State**: 6 schemas × 5 tables = 30 gold tables
  * **Metrics**: LTV, churn, sales trends, product performance, etc.

---

## 4. Streaming, Batch & Incremental Ingestion
- **Auto Loader**: For continuous streaming into Bronze
  * Supports schema evolution, incremental file arrival
  * Configured with cloudFiles format and checkpoint locations
- **Batch Loads**: Used for initial historical ingestion/testing
  * Current project uses batch-created sample data
- **Incremental Data**: Partitioned by ingestion time; supports regular updates
  * Add new files to landing zone → Auto Loader detects → Pipeline processes

---

## 5. Transformation Logic: Quality, Deduplication, Standardization
### Bronze → Silver
- **Null replacement** (COALESCE, IFNULL)
- **Case normalization** (UPPER, LOWER, INITCAP)
- **Type conversion** (string→date, string→timestamp)
- **Deduplication** (ROW_NUMBER w/ Window, DISTINCT)
- **Validation** (regex, business rules)
- **Data quality expectations** (@dlt.expect_or_drop, @dlt.expect_or_fail)

### Silver → Gold
- **Aggregations** (SUM, COUNT, AVG, MIN, MAX)
- **Window functions** (ROW_NUMBER, RANK, LAG, LEAD)
- **Multi-table joins** (INNER, LEFT, FULL)
- **Time-series analysis** (DATE_TRUNC, WINDOW)
- **Business metrics** (LTV, churn rate, conversion rates)

---

## 6. QA Test Suite: Case Coverage & Purpose
### Test Notebook: "QA Test Suite - Comprehensive Data Validation"
#### Test Categories (180+ Total Tests)
- **Schema Validation (30 tests)**: Does every table/column exist? Are types correct?
- **Data Quality (40 tests)**: Null checks; value accuracy; format validation
- **Completeness (15 tests)**: Critical fields present; no missing data
- **Transformation Logic (35 tests)**: Are transformations applied as expected?
- **Consistency (15 tests)**: Cross-layer counts/keys match; referential integrity
- **Freshness (10 tests)**: Is data up-to-date?
- **Anomaly Detection (25 tests)**: Look for outliers, edge cases, extreme values
- **Idempotency (10 tests)**: Can pipeline re-run safely?

### Detailed Test Case Examples

#### **Schema Validation Tests (SV-001 to SV-030)**
- **SV-001**: Required columns exist in bronze_users.user_raw
  - **Purpose**: Ensure source data has all expected fields
  - **Input**: bronze_users.user_raw columns
  - **Expected**: user_id, email, first_name, last_name, created_at, status, country present
  
- **SV-011**: user_id is numeric type across all layers
  - **Purpose**: Validate consistent data types through pipeline
  - **Input**: user_id column in bronze/silver/gold
  - **Expected**: IntegerType or LongType in all tables

- **SV-021**: Primary key columns are not nullable in Silver
  - **Purpose**: Ensure data integrity constraints
  - **Input**: Silver layer PK columns
  - **Expected**: Zero NULL values in user_id, order_id, product_id

#### **Data Quality Tests (DQ-001 to DQ-040)**
- **DQ-001**: Email completeness in Bronze users
  - **Purpose**: Check critical field completeness
  - **Input**: bronze_users.user_raw.email
  - **Expected**: <5% NULL emails
  
- **DQ-011**: Valid email format validation
  - **Purpose**: Ensure data accuracy
  - **Input**: Silver users.email
  - **Expected**: Matches regex pattern for valid emails
  
- **DQ-026**: Unique user_id post-deduplication
  - **Purpose**: Validate deduplication logic
  - **Input**: silver_users.users.user_id
  - **Expected**: Zero duplicate user_ids

#### **Transformation Logic Tests (TL-001 to TL-035)**
- **TL-001**: Bronze → Silver transformation correctness
  - **Purpose**: Validate data cleaning pipeline
  - **Input**: Record counts bronze vs silver
  - **Expected**: Silver count ≤ Bronze (after dedup/filtering)
  
- **TL-012**: Silver → Gold aggregation accuracy
  - **Purpose**: Ensure business metrics are correct
  - **Input**: gold_customer_analytics.customer_ltv calculations
  - **Expected**: LTV = SUM(order totals) per customer

#### **Business Rule Tests (BR-001 to BR-020)**
- **BR-001**: Order total = SUM(order_items.price * quantity)
- **BR-005**: Customer status valid ('active', 'inactive', 'suspended')
- **BR-010**: Shipment date >= Order date

> **For Each Test:**
- **Purpose**: What business/data problem does it address?
- **Input**: What table, column, or transformation?
- **Expected**: What is the pass/fail condition?
- **Severity**: ERROR (fails pipeline) vs WARNING (logs only)

### Running & Reviewing Tests
- QA suite runs as notebook or scheduled job
- Each test logs to `gold_customer_analytics.qa_test_results`
- Use provided SQL to review:
```sql
SELECT * FROM gold_customer_analytics.qa_test_results 
WHERE timestamp >= current_date() 
ORDER BY timestamp DESC;
```

---

## 7. Job Pipeline Setup & Orchestration
### Pipeline Notebook: "E-Commerce Pipeline Code"
- Structured as Bronze → Silver → Gold transformations
- Declarative API with DLT (@dlt.table)
- Materialized views, quality expectations, z-order
- **Current Status**: Pipeline code exists but NOT yet deployed as Lakeflow pipeline

### Job Orchestration
- **Databricks Asset Bundle (DAB)** defined in databricks.yml
- **"ecommerce_orchestrator" job** (when created):
  1. **Task 1**: Run pipeline update (Bronze → Silver → Gold)
  2. **Task 2**: Run QA Suite notebook
  3. **Task 3**: Send notification (email/Slack)
  4. **Task 4** (optional): Generate dashboard refresh

### Scheduling Options
- **Cron Schedule**: Set in databricks.yml or Jobs UI
  * Example: `0 0 8 * * ?` = Daily at 8am UTC
- **File Arrival Trigger**: Trigger when new files land in source path
- **Manual Trigger**: Run on-demand via UI or API
- **Continuous Mode**: Pipeline runs continuously (production)

---

## 8. 🚀 HOW TO RUN THE PROJECT & GET FINAL REPORT

### Option A: Manual Run (Quick Test - Recommended for First Time)

#### Step 1: Run the QA Suite Notebook
```
1. Navigate to: /Users/swapnilchhabilwad4@gmail.com/ecommerce_project/
2. Open: "E-Commerce QA Suite.ipynb"
3. Click: "Run All" button (top right)
4. Wait: ~2-5 minutes for completion
5. Scroll to bottom for summary report
```

#### Step 2: Review the Final Report
The notebook will display:
```
================================================================================
📊 QA SUITE SUMMARY REPORT
================================================================================

Total Tests: 40
✅ Passed: 38
❌ Failed: 2
⚠️  Errors: 0
🚨 Critical Failures: 0
⚠️  Warnings: 2

Success Rate: 95.0%

📋 Results by Category:
---------------------------------------------------
| category        | status  | count |
|-----------------|---------|-------|
| Schema          | PASSED  | 10    |
| Completeness    | PASSED  | 8     |
| Quality         | PASSED  | 15    |
| Quality         | WARNING | 2     |
| Consistency     | PASSED  | 5     |
| Freshness       | PASSED  | 3     |

⚠️  WARNINGS:
  ⚠️  Quality | Silver users.email format validation
  ⚠️  Quality | Orders reference valid users

================================================================================
✅ QA SUITE PASSED - All critical tests passed
================================================================================
```

#### Step 3: Query Detailed Results (SQL)
```sql
-- View all test results
SELECT 
    test_name,
    category,
    status,
    severity,
    execution_time_ms,
    error,
    timestamp
FROM gold_customer_analytics.qa_test_results
WHERE timestamp >= current_date()
ORDER BY timestamp DESC, category, test_name;

-- Summary by category
SELECT 
    category,
    status,
    COUNT(*) as test_count,
    ROUND(AVG(execution_time_ms), 2) as avg_execution_ms
FROM gold_customer_analytics.qa_test_results
WHERE timestamp >= current_date()
GROUP BY category, status
ORDER BY category, status;

-- Failed tests only
SELECT 
    test_name,
    category,
    severity,
    error,
    timestamp
FROM gold_customer_analytics.qa_test_results
WHERE status IN ('FAILED', 'ERROR')
  AND timestamp >= current_date()
ORDER BY severity DESC, timestamp DESC;
```

#### Step 4: Export Report (Optional)
```python
# In a notebook cell
report_df = spark.sql("""
    SELECT * FROM gold_customer_analytics.qa_test_results
    WHERE timestamp >= current_date()
""")

# Export to CSV
report_df.toPandas().to_csv('/dbfs/tmp/qa_report.csv', index=False)

# Or export to Excel
report_df.toPandas().to_excel('/dbfs/tmp/qa_report.xlsx', index=False)

print("✅ Report exported to /dbfs/tmp/qa_report.csv")
```

---

### Option B: Run Comprehensive QA Suite (180+ Tests)

#### Step 1: Run Full Test Suite
```
1. Open: "QA Test Suite - Comprehensive Data Validation.ipynb"
2. Click: "Run All"
3. Wait: ~10-20 minutes (runs 180+ tests)
4. Review category-by-category results
```

#### Step 2: Review Detailed Category Reports
The comprehensive suite provides:
- **Category 1: Schema Validation** (30 tests) - Column existence, types, constraints
- **Category 2: Data Quality** (40 tests) - Completeness, accuracy, validity
- **Category 3: Transformation Logic** (35 tests) - Bronze→Silver→Gold correctness
- **Category 4: Business Rules** (20 tests) - Domain-specific validations
- **Category 5: Data Reconciliation** (15 tests) - Cross-layer consistency
- **Category 6: Performance** (10 tests) - Query execution times
- **Category 7: Security & Compliance** (10 tests) - PII masking, access controls
- **Category 8: Integration** (15 tests) - Cross-domain consistency
- **Category 9: Edge Cases** (25 tests) - Nulls, special chars, extremes
- **Category 10: Regression** (10 tests) - Historical comparison
- **Category 11: Idempotency** (10 tests) - Re-run safety

---

### Option C: Automated Job Pipeline (Production)

#### Step 1: Create Databricks Job
```
1. Go to: Workflows → Jobs → Create Job
2. Job Name: "E-Commerce Data Pipeline & QA"
3. Add Task 1: "Run Transformation Pipeline"
   - Type: Notebook
   - Path: /Users/.../ecommerce_project/Transformation Practice - Bronze to Silver to Gold.ipynb
   - Cluster: Shared cluster or new job cluster
4. Add Task 2: "Run QA Suite" (depends on Task 1)
   - Type: Notebook
   - Path: /Users/.../ecommerce_project/E-Commerce QA Suite.ipynb
   - Cluster: Same as Task 1
5. Configure Schedule:
   - Trigger: Scheduled
   - Cron: 0 0 8 * * ? (Daily 8am UTC)
   - Timezone: UTC
6. Configure Alerts:
   - On Failure: your-email@company.com
   - On Success: team-email@company.com
7. Click: Create
```

#### Step 2: Run Job Manually (First Time)
```
1. Find your job in Jobs list
2. Click: "Run Now"
3. Monitor: View run progress
4. Review: Task outputs and logs
```

#### Step 3: Access Final Report
After job completes:
```sql
-- Latest job run results
SELECT 
    DATE(timestamp) as run_date,
    COUNT(*) as total_tests,
    SUM(CASE WHEN status = 'PASSED' THEN 1 ELSE 0 END) as passed,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed,
    ROUND(100.0 * SUM(CASE WHEN status = 'PASSED' THEN 1 ELSE 0 END) / COUNT(*), 2) as pass_rate
FROM gold_customer_analytics.qa_test_results
GROUP BY DATE(timestamp)
ORDER BY run_date DESC
LIMIT 30;
```

---

### Option D: Using Lakeflow Pipeline (Advanced)

#### Step 1: Create Lakeflow Pipeline
```
1. Go to: Data Engineering → Pipelines → Create Pipeline
2. Pipeline Name: "E-Commerce Medallion Pipeline"
3. Notebook Libraries: Add "E-Commerce Pipeline Code.ipynb"
4. Target: Catalog = "main", Schema = "default"
5. Storage Location: /tmp/ecommerce_pipeline
6. Cluster Mode: Enhanced autoscaling
7. Pipeline Mode: Triggered (or Continuous for production)
8. Click: Create
```

#### Step 2: Start Pipeline
```
1. Click: Start
2. Monitor: Pipeline graph (Bronze → Silver → Gold)
3. Check: Data quality expectations (pass/fail rates)
4. View: Event logs for detailed execution
```

#### Step 3: Add QA Job to Pipeline
```
1. Create job as in Option C
2. Add file arrival trigger:
   - Trigger: File arrival
   - Path: /tmp/ecommerce_landing/
3. Task 1: Pipeline update
4. Task 2: QA Suite (depends on Task 1)
```

---

### 📊 Understanding the Final Report

#### Report Components

**1. Summary Metrics**
- Total Tests Executed
- Pass/Fail/Error Counts
- Success Rate Percentage
- Critical Failures (pipeline-blocking)
- Warnings (non-blocking)

**2. Category Breakdown**
- Tests by category and status
- Execution time per category
- Trend comparison (if historical data exists)

**3. Failed Test Details**
- Test name and category
- Severity level (ERROR vs WARNING)
- Error message or description
- Table/column affected
- Suggested remediation

**4. Test Results Table** (`gold_customer_analytics.qa_test_results`)
Schema:
```
test_name         : string   - Name of the test
category          : string   - Test category (Schema, Quality, etc.)
status            : string   - PASSED, FAILED, ERROR
severity          : string   - ERROR (critical) or WARNING
execution_time_ms : long     - Time taken to run test
error             : string   - Error message (if failed)
timestamp         : timestamp- When test was executed
table_name        : string   - Table being tested
test_query        : string   - SQL query used for test
expected_result   : string   - What was expected
actual_result     : string   - What was found
```

**5. Exit Code**
- `0`: All critical tests passed ✅
- `1`: One or more critical tests failed ❌

---

### 📈 Viewing Historical Test Trends

```sql
-- Daily test pass rate over time
CREATE OR REPLACE VIEW qa_trends AS
SELECT 
    DATE(timestamp) as test_date,
    COUNT(*) as total_tests,
    SUM(CASE WHEN status = 'PASSED' THEN 1 ELSE 0 END) as passed,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed,
    ROUND(100.0 * SUM(CASE WHEN status = 'PASSED' THEN 1 ELSE 0 END) / COUNT(*), 2) as pass_rate
FROM gold_customer_analytics.qa_test_results
GROUP BY DATE(timestamp)
ORDER BY test_date DESC;

SELECT * FROM qa_trends LIMIT 30;
```

```sql
-- Category performance over time
SELECT 
    category,
    DATE(timestamp) as test_date,
    COUNT(*) as total,
    SUM(CASE WHEN status = 'PASSED' THEN 1 ELSE 0 END) as passed,
    ROUND(100.0 * SUM(CASE WHEN status = 'PASSED' THEN 1 ELSE 0 END) / COUNT(*), 2) as pass_rate
FROM gold_customer_analytics.qa_test_results
WHERE timestamp >= current_date() - INTERVAL 7 DAYS
GROUP BY category, DATE(timestamp)
ORDER BY test_date DESC, category;
```

---

### 🎯 Quick Start Command Summary

```bash
# Option A: Manual Notebook Run
1. Open "E-Commerce QA Suite.ipynb"
2. Click "Run All"
3. Review results at bottom of notebook

# Option B: Run via Databricks CLI (if job exists)
databricks jobs run-now --job-id <job_id>

# Option C: Query latest results
SELECT * FROM gold_customer_analytics.qa_test_results 
WHERE timestamp >= current_date() 
ORDER BY timestamp DESC;

# Option D: Export report
spark.sql("SELECT * FROM gold_customer_analytics.qa_test_results").toPandas().to_csv("qa_report.csv")
```

---

### ⚠️ Important Notes for Report Generation

1. **First-Time Setup**: Tables must exist before running QA
   - Run sample data generation notebook first if starting fresh
   - Ensure all Bronze, Silver, Gold schemas are populated

2. **Compute Requirements**:
   - Minimum: 2-node cluster (or serverless compute)
   - Recommended: 4-node cluster for comprehensive suite
   - QA Suite runtime: 2-5 minutes (basic), 10-20 minutes (comprehensive)

3. **Report Retention**:
   - Results stored permanently in `gold_customer_analytics.qa_test_results`
   - Partition by date for efficient querying
   - Consider archiving old results (>90 days)

4. **Alerting**:
   - Configure job alerts for automatic notifications
   - Set up Slack/Teams webhooks for real-time alerts
   - Create dashboards to visualize QA trends

---

## 9. Testing and Validation: Step-by-Step Instructions

### Manual Dataset Testing
1. **Open QA Suite notebook**
2. **Click "Run All"**
3. **Review summary**: Counts, failures, warnings
4. **Use SQL for detailed failures**:
```sql
SELECT test_name, category, error 
FROM gold_customer_analytics.qa_test_results
WHERE status = 'FAILED' AND timestamp >= current_date();
```

### Pipeline Validation Workflow
1. **Run pipeline once** (notebook or job)
2. **Run QA notebook** (or as job task)
3. **Validate transformations**:
   * Raw → Cleaned: Are nulls reduced, duplicates removed?
   * Cleaned → Analytics: Are metrics accurate?
4. **If datasets grow (incremental)**:
   * Simulate file arrivals in bronze landing zone
   * Pipeline will process new files automatically
   * QA will validate on new data

### Full Dataset Testing
Currently, the project runs on **sample data (10 records per table)**. To test the full dataset:

#### Step 1: Verify Full Dataset Availability
```sql
-- Check if larger datasets exist in catalog
SHOW SCHEMAS LIKE '*bronze*';
SHOW TABLES IN bronze_users;

-- Check record counts
SELECT 'bronze_users.user_raw' as table_name, COUNT(*) as record_count FROM bronze_users.user_raw
UNION ALL
SELECT 'silver_users.users', COUNT(*) FROM silver_users.users
UNION ALL
SELECT 'gold_customer_analytics.customer_ltv', COUNT(*) FROM gold_customer_analytics.customer_ltv;
```

#### Step 2: Update Source Paths (if needed)
Edit "E-Commerce Pipeline Code.ipynb":
```python
# Change from sample to full dataset path
BRONZE_SOURCE_PATH = "s3://your-bucket/ecommerce-landing/"  # Production path
# or
BRONZE_SOURCE_PATH = "/Volumes/main/default/ecommerce_data/"  # UC Volume

# Ensure checkpoint path is separate
CHECKPOINT_PATH = "/tmp/ecommerce_checkpoints_full/"
```

#### Step 3: Remove LIMIT Clauses
In QA notebooks, remove any LIMIT or SAMPLE clauses:
```python
# Before:
df = spark.table("bronze_users.user_raw").limit(100)

# After (full dataset):
df = spark.table("bronze_users.user_raw")
```

#### Step 4: Run Full Pipeline
1. Run transformation pipeline (may take longer with full data)
2. Run QA suite on full dataset
3. Monitor compute resources and execution time

#### Step 5: Performance Considerations
For large datasets:
- Increase cluster size (more workers)
- Enable Photon acceleration
- Use Delta Lake optimization (Z-ORDER, OPTIMIZE)
- Consider partitioning by date/region
- Set appropriate memory configs

### Incremental Testing

#### Scenario: New Data Arrives Daily
```python
# Simulate daily data arrival
import datetime

# Add new records to bronze landing zone
new_date = datetime.date.today()
new_orders = spark.sql(f"""
    SELECT 
        1001 + row_number() OVER (ORDER BY order_id) as order_id,
        user_id,
        '{new_date}' as order_date,
        total_amount,
        status
    FROM bronze_orders.orders_raw
    LIMIT 50
""")

# Write to landing zone
new_orders.write.mode("append").json("/tmp/ecommerce_landing/orders/")

# Pipeline will detect and process automatically
```

#### Verify Incremental Processing
```sql
-- Check if new data was processed
SELECT 
    DATE(ingestion_timestamp) as ingestion_date,
    COUNT(*) as records_ingested
FROM bronze_orders.orders_raw
GROUP BY DATE(ingestion_timestamp)
ORDER BY ingestion_date DESC;

-- Verify propagation through layers
SELECT 'Bronze' as layer, COUNT(*) FROM bronze_orders.orders_raw WHERE DATE(ingestion_timestamp) = current_date()
UNION ALL
SELECT 'Silver', COUNT(*) FROM silver_orders.orders WHERE DATE(ingestion_timestamp) = current_date()
UNION ALL
SELECT 'Gold', COUNT(*) FROM gold_sales_analytics.daily_sales WHERE sale_date = current_date();
```

#### Run QA on Incremental Data
```python
# Filter QA tests to today's data only
run_test(
    "Incremental Data Validation",
    "Freshness",
    f"""SELECT COUNT(*) as cnt 
        FROM silver_orders.orders 
        WHERE DATE(ingestion_timestamp) = current_date()""",
    lambda df: df.first().cnt > 0  # Expect at least some records today
)
```

---

## 10. Monitoring, Observability & Logging

### Pipeline Event Logs
- **Location**: Data Engineering → Pipelines → [Pipeline Name] → Event Logs
- **Information**: Ingestion rates, data quality metrics, errors, warnings
- **Monitoring**: Real-time progress, bottlenecks, failures

### QA Suite Results Dashboard
Create a dashboard to visualize QA trends:
```sql
-- Widget 1: Daily Pass Rate
SELECT DATE(timestamp) as date, 
       ROUND(100.0 * SUM(CASE WHEN status = 'PASSED' THEN 1 ELSE 0 END) / COUNT(*), 2) as pass_rate
FROM gold_customer_analytics.qa_test_results
WHERE timestamp >= current_date() - INTERVAL 30 DAYS
GROUP BY DATE(timestamp)
ORDER BY date;

-- Widget 2: Test Count by Category
SELECT category, status, COUNT(*) as count
FROM gold_customer_analytics.qa_test_results
WHERE timestamp >= current_date()
GROUP BY category, status;

-- Widget 3: Slowest Tests
SELECT test_name, category, execution_time_ms
FROM gold_customer_analytics.qa_test_results
WHERE timestamp >= current_date()
ORDER BY execution_time_ms DESC
LIMIT 10;
```

### Data Lineage
- **Location**: Data Explorer → [Table] → Lineage tab
- **View**: Upstream sources, downstream consumers, transformation logic
- **Use Cases**: Impact analysis, root cause analysis, compliance

### Alerts Configuration
In databricks.yml or Jobs UI:
```yaml
email_notifications:
  on_failure: ["data-team@company.com", "manager@company.com"]
  on_success: ["data-team@company.com"]
  
webhook_notifications:
  on_failure:
    - id: "slack-webhook"
      url: "https://hooks.slack.com/services/..."
```

---

## 11. Troubleshooting & Best Practices

### Common Issues & Solutions

#### Issue 1: QA Tests Failing
**Symptom**: Multiple tests show FAILED status

**Diagnosis**:
```sql
-- See which tests failed and why
SELECT test_name, category, error
FROM gold_customer_analytics.qa_test_results
WHERE status = 'FAILED' AND timestamp >= current_date()
ORDER BY category;
```

**Solutions**:
- **Schema validation failures**: Check if tables/columns exist, correct data types
- **Quality failures**: Investigate data at source (Bronze layer)
- **Consistency failures**: Check join keys, referential integrity
- **Freshness failures**: Ensure pipeline ran recently, data is updating

#### Issue 2: Pipeline Not Processing Full Dataset
**Symptom**: Only partial data in Silver/Gold layers

**Diagnosis**:
```sql
-- Compare record counts across layers
SELECT 'Bronze' as layer, COUNT(*) FROM bronze_users.user_raw
UNION ALL
SELECT 'Silver', COUNT(*) FROM silver_users.users
UNION ALL
SELECT 'Gold', COUNT(*) FROM gold_customer_analytics.customer_ltv;
```

**Solutions**:
- Check for LIMIT clauses in transformation logic
- Verify source path contains all data files
- Review data quality expectations (may be dropping records)
- Check partition filters in queries
- Increase cluster resources for large datasets

#### Issue 3: Incremental Data Not Updating
**Symptom**: New files added but pipeline not processing

**Diagnosis**:
- Check pipeline event logs for errors
- Verify checkpoint location is correct
- Check file arrival trigger configuration

**Solutions**:
- Clear checkpoint if schema changed: `dbutils.fs.rm("/tmp/checkpoints", True)`
- Verify file format matches expectation (JSON/CSV/Parquet)
- Check file permissions and path access
- Ensure Auto Loader configuration is correct

#### Issue 4: QA Suite Takes Too Long
**Symptom**: Comprehensive suite runs >30 minutes

**Solutions**:
- Run tests in parallel where possible
- Skip non-critical tests for daily runs
- Create tiered QA (quick daily, comprehensive weekly)
- Cache intermediate DataFrames
- Increase cluster size

### Best Practices

#### Testing Strategy
1. **Tiered Approach**:
   - **Smoke Tests** (5 min): Critical path validation, run on every commit
   - **Daily Tests** (10 min): Full QA suite, run nightly
   - **Comprehensive Tests** (30 min): 180+ tests, run weekly

2. **Test Independence**:
   - Each test should be self-contained
   - Tests should not depend on execution order
   - Use test fixtures for setup/teardown

3. **Error Handling**:
   - Distinguish between ERROR (critical) and WARNING (non-blocking)
   - Log detailed error messages
   - Include remediation suggestions in test output

#### Data Quality
1. **Expectations at Right Layer**:
   - Bronze: Basic schema validation only
   - Silver: Strict quality expectations
   - Gold: Business rule validation

2. **Gradual Strictness**:
   - Start with WARNING severity
   - Promote to ERROR after validation
   - Avoid blocking pipeline unnecessarily

3. **Documentation**:
   - Document every expectation
   - Explain business rationale
   - Update as requirements change

---

## 12. Extending & Maintaining

### Adding New Test Cases

#### Step 1: Identify Need
- New business rule introduced
- Data quality issue discovered
- Edge case found in production
- Compliance requirement added

#### Step 2: Write Test
In QA notebook:
```python
# Template for new test
def test_new_business_rule():
    """
    Test: [TEST-ID] - Description
    Purpose: Why this test is needed
    Expected: What should pass/fail
    """
    result = spark.sql("""
        SELECT COUNT(*) as violation_count
        FROM silver_orders.orders
        WHERE [your business rule condition]
    """)
    
    assert result.first().violation_count == 0, f"Found {result.first().violation_count} violations"
    
# Register test
run_test(
    test_name="New Business Rule Validation",
    test_category="Business Rules",
    query="[your SQL query]",
    expected_condition=lambda df: df.first().violation_count == 0,
    severity="ERROR"  # or "WARNING"
)
```

#### Step 3: Document Test
Add to this guide:
- Test ID and name
- Purpose and business context
- Expected behavior
- Severity level
- Remediation steps if fails

### Adding New Data Domains

#### Step 1: Create Bronze Schema
```sql
CREATE SCHEMA IF NOT EXISTS bronze_new_domain
COMMENT 'Raw data for new domain';

-- Create tables
CREATE TABLE IF NOT EXISTS bronze_new_domain.entity_raw (
    entity_id LONG,
    attribute1 STRING,
    attribute2 DOUBLE,
    ingestion_timestamp TIMESTAMP,
    source_file STRING
) USING DELTA;
```

#### Step 2: Add Silver Transformations
```python
@dlt.table(
    name="silver_new_domain.entity_clean",
    comment="Cleaned entity data"
)
@dlt.expect_or_drop("valid_entity_id", "entity_id IS NOT NULL")
def entity_clean():
    return (
        dlt.read("bronze_new_domain.entity_raw")
        .withColumn("attribute1_upper", upper(col("attribute1")))
        .dropDuplicates(["entity_id"])
    )
```

#### Step 3: Add Gold Analytics
```python
@dlt.table(
    name="gold_new_analytics.entity_summary",
    comment="Entity summary metrics"
)
def entity_summary():
    return (
        dlt.read("silver_new_domain.entity_clean")
        .groupBy("attribute1_upper")
        .agg(
            count("*").alias("total_count"),
            avg("attribute2").alias("avg_value")
        )
    )
```

#### Step 4: Add QA Tests
```python
# Schema validation
run_test("New Domain Schema Exists", "Schema", 
         "SHOW SCHEMAS LIKE 'bronze_new_domain'",
         lambda df: df.count() == 1)

# Data quality
run_test("New Domain Data Completeness", "Quality",
         "SELECT COUNT(*) FROM bronze_new_domain.entity_raw WHERE entity_id IS NULL",
         lambda df: df.first()['count(1)'] == 0)
```

### Maintenance Schedule

#### Daily
- Monitor QA test results
- Review failed tests
- Check data freshness

#### Weekly
- Run comprehensive test suite
- Review test performance
- Update test documentation

#### Monthly
- Audit test coverage
- Review and remove obsolete tests
- Update business rule validations
- Optimize slow-running tests

#### Quarterly
- Review data quality trends
- Update testing strategy
- Train new team members
- Audit data lineage

---

## Appendix: How New Testers Should Work

### Onboarding Checklist
- [ ] Read this complete guide
- [ ] Review all referenced notebooks
- [ ] Understand Medallion architecture (Bronze/Silver/Gold)
- [ ] Run QA Suite manually at least once
- [ ] Review SQL queries for failed tests
- [ ] Understand job orchestration workflow
- [ ] Learn how to interpret final reports
- [ ] Practice simulating incremental data arrivals
- [ ] Know how to add new test cases
- [ ] Understand severity levels (ERROR vs WARNING)

### Daily Testing Workflow
1. **Morning**: Check overnight job runs
   ```sql
   SELECT * FROM gold_customer_analytics.qa_test_results 
   WHERE DATE(timestamp) = current_date();
   ```

2. **Review Failures**: Investigate any failed tests
   - Check error messages
   - Query affected tables
   - Verify data at source
   - Document findings

3. **Spot Check**: Manually validate 1-2 random metrics
   ```sql
   -- Example: Verify customer LTV calculation
   SELECT 
       u.user_id,
       SUM(o.total_amount) as calculated_ltv,
       c.lifetime_value as gold_ltv
   FROM silver_users.users u
   JOIN silver_orders.orders o ON u.user_id = o.user_id
   JOIN gold_customer_analytics.customer_ltv c ON u.user_id = c.user_id
   GROUP BY u.user_id, c.lifetime_value
   HAVING ABS(calculated_ltv - gold_ltv) > 0.01;
   ```

4. **Report**: Summarize findings to team
   - Pass/fail summary
   - Critical issues found
   - Tickets created
   - Trends observed

### Testing New Pipeline Changes
1. **Pre-Deployment**: Run full QA suite on development
2. **Deploy**: Use blue/green or canary deployment
3. **Post-Deployment**: Run QA immediately
4. **Monitor**: Watch for 24-48 hours
5. **Rollback Plan**: Document revert procedure

### When to Add New Tests
- New business rule added
- Bug found in production
- Edge case discovered
- Data quality issue observed
- Compliance requirement introduced
- New data source added
- Schema change implemented

### Escalation Process
1. **WARNING** (non-blocking):
   - Log in tracking system
   - Review in weekly meeting
   - Fix in next sprint

2. **ERROR** (critical):
   - Immediate investigation
   - Notify data engineering team
   - Document in incident log
   - Fix ASAP (same day if possible)
   - Post-mortem after resolution

---

## Quick Reference

### Key Notebook Paths
```
E-Commerce Pipeline Code:
  /Users/swapnilchhabilwad4@gmail.com/ecommerce_project/E-Commerce Pipeline Code.ipynb

E-Commerce QA Suite (Basic - 40 tests):
  /Users/swapnilchhabilwad4@gmail.com/ecommerce_project/E-Commerce QA Suite.ipynb

Comprehensive QA Suite (180+ tests):
  /Users/swapnilchhabilwad4@gmail.com/ecommerce_project/QA Test Suite - Comprehensive Data Validation.ipynb

Sample Data Generator:
  /Users/swapnilchhabilwad4@gmail.com/ecommerce_project/E-Commerce Medallion Architecture Sample Data.ipynb
```

### Key Tables
```
QA Results: gold_customer_analytics.qa_test_results
Bronze Layer: bronze_users, bronze_orders, bronze_products, bronze_payments, bronze_shipments, bronze_reviews
Silver Layer: silver_users, silver_orders, silver_products, silver_payments, silver_shipments, silver_reviews
Gold Layer: gold_customer_analytics, gold_sales_analytics, gold_product_analytics, gold_payment_analytics, gold_logistics_analytics, gold_feedback_analytics
```

### Important Commands
```sql
-- View latest QA results
SELECT * FROM gold_customer_analytics.qa_test_results WHERE timestamp >= current_date() ORDER BY timestamp DESC;

-- Check data counts
SELECT COUNT(*) FROM bronze_users.user_raw;
SELECT COUNT(*) FROM silver_users.users;
SELECT COUNT(*) FROM gold_customer_analytics.customer_ltv;

-- View failed tests
SELECT test_name, category, error FROM gold_customer_analytics.qa_test_results WHERE status = 'FAILED';
```

---

**📍 Documentation Location**: This guide is saved at:
`/Users/swapnilchhabilwad4@gmail.com/ecommerce_project/E-COMMERCE_PROJECT_COMPLETE_GUIDE.md`

*For further help, refer to README.md, QUICKSTART.md, and Databricks documentation.*

---

**Last Updated**: 2025-01-26  
**Version**: 1.0  
**Maintained By**: Data Engineering Team
