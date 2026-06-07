# 🏗️ E-Commerce Medallion Architecture - Automated Data Platform

## Overview

Automated data platform implementing the Medallion Architecture (Bronze → Silver → Gold) with:

* ⚡ **Streaming/Incremental Processing** - Lakeflow Spark Declarative Pipelines
* 🛡️ **Data Quality Automation** - Comprehensive QA Suite (40+ to 180+ tests)
* 🔄 **CI/CD Pipeline** - Databricks Asset Bundles & GitHub Actions
* 📊 **Multi-Environment Deployment** - Dev, Staging, Production
* 🗃️ **90 Tables Across 18 Schemas** - 6 business domains (Users, Orders, Products, Payments, Shipments, Reviews)

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│  📁 Data Landing Zone (S3/ADLS/GCS)                        │
│  - users/*.json                                             │
│  - orders/*.json                                            │
│  - products/*.json                                          │
└──────────────────┬──────────────────────────────────────────┘
                   │ Auto Loader (Incremental)
                   ▼
┌─────────────────────────────────────────────────────────────┐
│  🥉 BRONZE LAYER - Streaming Tables (30 Tables)            │
│  - Raw data ingestion with schema evolution                 │
│  - Audit columns (_ingestion_timestamp, _source_file)       │
│  - Deliberate quality issues (nulls, casing, duplicates)    │
└──────────────────┬──────────────────────────────────────────┘
                   │ Data Quality Expectations
                   ▼
┌─────────────────────────────────────────────────────────────┐
│  🥈 SILVER LAYER - Cleaned & Validated (30 Tables)         │
│  - Standardization (case, format, types)                    │
│  - Null handling and default values                         │
│  - Deduplication and validation                             │
│  - Quality expectations (expect_or_drop, expect_or_fail)    │
└──────────────────┬──────────────────────────────────────────┘
                   │ Business Aggregations
                   ▼
┌─────────────────────────────────────────────────────────────┐
│  🥇 GOLD LAYER - Analytics Ready (30 Tables)               │
│  - Pre-computed metrics and KPIs                            │
│  - Customer LTV, Daily Sales, Product Performance           │
│  - Customer segments, churn analysis, cohorts              │
│  - Product recommendations, fraud detection                 │
│  - Optimized for dashboards and ML                          │
└──────────────────┬──────────────────────────────────────────┘
                   │ QA Suite
                   ▼
┌─────────────────────────────────────────────────────────────┐
│  🧪 QUALITY ASSURANCE (180+ Tests)                          │
│  - Schema validation (30 tests)                              │
│  - Data quality & completeness (40 tests)                   │
│  - Transformation logic validation (35 tests)               │
│  - Business rules & consistency (20+ tests)                 │
│  - Anomaly detection, freshness, edge cases                 │
└─────────────────────────────────────────────────────────────┘
```

---

## 📂 Project Structure

```
ecommerce_project/
├── databricks.yml                              # Asset Bundle config (3 environments)
├── README.md                                   # This file
├── QUICKSTART.md                               # 10-minute quick start guide
├── E-COMMERCE_PROJECT_COMPLETE_GUIDE.md        # Complete end-to-end guide
├── manifest.mf                                 # Notebook export manifest
│
├── .github/
│   └── workflows/
│       └── deploy.yml                          # GitHub Actions CI/CD
│
├── E-Commerce Pipeline Code.ipynb              # Lakeflow SDP definitions (388 lines)
│   └── (Bronze → Silver → Gold transformations)
│
├── E-Commerce QA Suite.ipynb                   # Standard QA tests (40+ tests, 528 lines)
│
├── QA Test Suite - Comprehensive Data Validation.ipynb  # Full QA (180+ tests, 3766 lines)
│
├── E-Commerce Medallion Architecture Sample Data.ipynb  # Sample data generator (90 tables, 1588 lines)
│
├── Transformation Practice - Bronze to Silver to Gold.ipynb  # Educational notebook (839 lines)
│
└── resources/
    └── job-config.yml                          # Additional job configs
```

---

## 🗃️ Data Inventory: 90 Tables Across 18 Schemas

### 🥉 Bronze Layer (Raw Data - 30 Tables)
| Domain | Tables | Quality Issues in Data |
|--------|--------|----------------------|
| 👥 **Users** (bronze_users) | user_raw, user_profiles_raw, user_addresses_raw, user_preferences_raw, user_activity_raw | Null emails, invalid formats, inconsistent casing |
| 🛒 **Orders** (bronze_orders) | orders_raw, order_items_raw, order_status_raw, order_refunds_raw, order_discounts_raw | Null amounts, inconsistent statuses, missing dates |
| 📱 **Products** (bronze_products) | products_raw, product_categories_raw, product_inventory_raw, product_pricing_raw, product_attributes_raw | Null prices, inconsistent categories, missing descriptions |
| 💳 **Payments** (bronze_payments) | payment_transactions_raw, payment_methods_raw, payment_gateways_raw, payment_refunds_raw, payment_fees_raw | Null amounts, inconsistent methods, missing dates |
| 🚚 **Shipments** (bronze_shipments) | shipment_tracking_raw, shipment_events_raw, shipment_carriers_raw, shipment_addresses_raw, shipment_costs_raw | Missing tracking numbers, inconsistent carrier names |
| ⭐ **Reviews** (bronze_reviews) | reviews_raw, review_ratings_raw, review_votes_raw, review_responses_raw, review_moderation_raw | Null review text, inconsistent moderation status |

### 🥈 Silver Layer (Cleaned Data - 30 Tables)
| Domain | Tables | Transformations Applied |
|--------|--------|------------------------|
| 👥 **Users** (silver_users) | users, user_profiles, user_addresses, user_preferences, user_activity | COALESCE nulls, LOWER/UPPER standardization, type casting |
| 🛒 **Orders** (silver_orders) | orders, order_items, order_status_history, refunds, discounts_applied | Null handling, status normalization, date conversion |
| 📱 **Products** (silver_products) | products, product_categories, product_inventory, product_pricing_history, product_attributes | Deduplication, initcap categories, null price handling |
| 💳 **Payments** (silver_payments) | payment_transactions, payment_methods, payment_gateways, payment_refunds, payment_fees | Standardization, type casting, null amount handling |
| 🚚 **Shipments** (silver_shipments) | shipment_tracking, carriers, shipment_addresses, shipment_events, shipment_costs | Carrier name initcap, address standardization, cost handling |
| ⭐ **Reviews** (silver_reviews) | reviews, ratings, review_responses, review_votes, review_status | Date conversion, status standardization, null filtering |

### 🥇 Gold Layer (Analytics - 30 Tables)
| Domain | Tables | Key Metrics |
|--------|--------|-------------|
| 👥 **Customer Analytics** (gold_customer_analytics) | customer_ltv, customer_segments, customer_cohorts, customer_churn, customer_engagement | LTV, value segments, cohort analysis, churn risk, engagement scores |
| 💰 **Sales Analytics** (gold_sales_analytics) | daily_sales, product_performance, revenue_trends, discount_effectiveness, refund_analysis | Daily revenue, product sales, monthly trends, discount ROI, refund patterns |
| 📊 **Product Analytics** (gold_product_analytics) | product_popularity, inventory_turnover, pricing_optimization, category_performance, product_recommendations | Units sold, stock levels, profit margins, category performance, frequently bought together |
| 💵 **Payment Analytics** (gold_payment_analytics) | payment_success_rates, gateway_performance, payment_method_distribution, fraud_detection, payment_trends | Success rates by method, gateway comparison, payment mix, risk levels, monthly trends |
| 📦 **Logistics Analytics** (gold_logistics_analytics) | delivery_performance, carrier_efficiency, shipping_cost_analysis, delivery_time_analysis, shipment_volume_trends | Delivery rates, cost efficiency, regional costs, delivery times, volume trends |
| 💬 **Feedback Analytics** (gold_feedback_analytics) | review_sentiment, rating_distribution, product_feedback_summary, review_trends, customer_satisfaction | Sentiment classification, star breakdown, detailed ratings, trends over time, satisfaction levels |

---

## 🔄 Data Flow & Pipeline Architecture

The pipeline processes data through three layers using Lakeflow Spark Declarative Pipelines (DLT):

### 🥉 Bronze Layer - Streaming Ingestion
- **Pattern**: `spark.readStream.format("cloudFiles")` with Auto Loader
- **Schema Evolution**: `cloudFiles.schemaEvolutionMode = "addNewColumns"`
- **Audit Columns**: `_ingestion_timestamp` (current_timestamp), `_source_file` (input_file_name)
- **Z-Order**: Optimized on key columns (user_id, order_id, product_id)
- **Key Tables**: bronze_users_stream, bronze_orders_stream, bronze_products_stream

### 🥈 Silver Layer - Data Quality
- **Expectations**: `@dlt.expect_or_drop` (drop bad records), `@dlt.expect_or_fail` (fail pipeline), `@dlt.expect` (warn only)
- **Transformations**:
  - `COALESCE(col, default_value)` for null handling
  - `lower()`/`upper()`/`initcap()` for case standardization
  - `to_date()`/`to_timestamp()` for type conversion
  - Email validation via regex: `RLIKE '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$'`
- **Key Tables**: silver_users_clean, silver_orders_clean, silver_products_clean

### 🥇 Gold Layer - Analytics
- **Aggregations**: SUM, COUNT, AVG, MIN, MAX, COUNT DISTINCT
- **Joins**: Multi-table joins (users ↔ orders ↔ order_items ↔ products ↔ reviews)
- **Window Functions**: RANK, ROW_NUMBER for product performance ranking
- **Business Logic**:
  - Customer Lifetime Value (LTV) = SUM of all order amounts
  - Customer Segments: High Value (LTV ≥ $500), Medium ($200-$500), Low (< $200)
  - Churn: >90 days since last order = Churned, >30 days = At Risk
  - Product Recommendations: Frequently bought together (market basket analysis)
  - Fraud Detection: Failed payments over $500 = High Risk
- **Key Tables**: gold_customer_ltv, gold_daily_sales, gold_product_performance

---

## 🚀 How to Run This Project in Databricks

### Option 1: Quick Start (Generate Sample Data + Run QA)

#### Step 1: Import Notebooks into Databricks

1. Log in to your Databricks workspace
2. Go to **Workspace** → **Users** → **Your User Folder**
3. Click **Create** → **Folder** → Name it `ecommerce_project`
4. Inside the folder, click **Import** → **Upload Files**
5. Import all `.py` files from this project (they will be converted to notebooks automatically)

Alternatively, use the Databricks CLI:

```bash
# Install Databricks CLI
pip install databricks-cli

# Configure authentication
databricks configure --token

# Create workspace folder and import notebooks
databricks workspace mkdirs /Users/<your-email>/ecommerce_project

# Import each notebook
databricks workspace import \
  --file "E-Commerce Medallion Architecture Sample Data.py" \
  --language PYTHON \
  --format SOURCE \
  --overwrite \
  /Users/<your-email>/ecommerce_project/E-Commerce Medallion Architecture Sample Data

databricks workspace import \
  --file "E-Commerce Pipeline Code.py" \
  --language PYTHON \
  --format SOURCE \
  --overwrite \
  /Users/<your-email>/ecommerce_project/E-Commerce Pipeline Code

databricks workspace import \
  --file "E-Commerce QA Suite.py" \
  --language PYTHON \
  --format SOURCE \
  --overwrite \
  /Users/<your-email>/ecommerce_project/E-Commerce QA Suite
```

#### Step 2: Generate Sample Data

1. Open the **E-Commerce Medallion Architecture Sample Data** notebook
2. Attach it to a cluster (Runtime 15.4 LTS or later recommended)
3. Click **Run All**
4. This will create all **90 tables** across Bronze, Silver, and Gold layers
5. ✅ Expected output: "COMPLETE: All 90 tables created across Bronze, Silver, and Gold layers!"

```python
# Verify tables were created (run in any notebook)
spark.sql("SHOW CATALOGS").show()
spark.sql("SHOW SCHEMAS").show()
spark.sql("SELECT COUNT(*) as table_count FROM information_schema.tables").show()
```

#### Step 3: Run the Standard QA Suite

1. Open the **E-Commerce QA Suite** notebook
2. Attach it to a cluster
3. Click **Run All**
4. The suite will execute 40+ tests across 6 categories
5. Review the summary report at the end

```python
# Expected output summary:
# ✅ QA SUITE PASSED - All critical tests passed
# Or if some tests fail:
# ❌ QA SUITE FAILED - X critical test(s) failed
```

#### Step 4: Run the Comprehensive QA Suite (180+ Tests)

1. Open the **QA Test Suite - Comprehensive Data Validation** notebook
2. Attach it to a cluster
3. Click **Run All**
4. This runs tests across 11 categories:
   - Schema Validation (30 tests)
   - Data Quality (40 tests)
   - Transformation Logic (35 tests)
   - Business Rules (20 tests)
   - Data Reconciliation (15+ tests)
   - Performance (10+ tests)
   - Security & Compliance (10+ tests)
   - Integration (15+ tests)
   - Edge Cases (25+ tests)
   - Regression (10+ tests)
   - Idempotency (10+ tests)

#### Step 5: Practice Transformations

1. Open the **Transformation Practice - Bronze to Silver to Gold** notebook
2. Attach it to a cluster
3. Follow along with the guided exercises covering:
   - Data cleaning patterns (NULL handling, standardization)
   - Type conversions (dates, timestamps)
   - Aggregation techniques (LTV, segments)
   - Window functions (ranking, running totals)
   - Data quality validation

---

### Option 2: Deploy with Databricks Asset Bundles (Full Automation)

#### Step 1: Prerequisites

```bash
# Install Databricks CLI
pip install databricks-cli

# Verify installation
databricks --version

# Configure authentication with token
databricks configure --token

# OR configure with Azure AD / Service Principal
# databricks configure --aad-token
```

#### Step 2: Configure Environment

Edit `databricks.yml` to customize for your workspace:

```yaml
variables:
  catalog_name:
    description: Unity Catalog name for the environment
    default: main  # Change to your catalog name

  landing_zone_path:
    description: Cloud storage path for data landing zone
    default: /tmp/ecommerce_landing  # Change to your S3/ADLS/GCS path

  checkpoint_path:
    description: Path for streaming checkpoints
    default: /tmp/ecommerce_checkpoints  # Change to your checkpoint path
```

#### Step 3: Validate Bundle

```bash
cd ecommerce_project

# Validate for development environment
databricks bundle validate -t dev

# Validate for production
databricks bundle validate -t prod

# Expected output: "Validation OK!"
```

#### Step 4: Deploy to Development

```bash
# Deploy to dev environment
databricks bundle deploy -t dev

# Expected output:
# Deployed bundle 'ecommerce_medallion' to target 'dev'
# Created pipeline 'ecommerce_pipeline'
# Created job 'ecommerce_orchestrator'
```

#### Step 5: Run the Orchestrator

```bash
# Run the orchestrator job
databricks bundle run ecommerce_orchestrator -t dev

# This will execute:
# Task 1: Run Pipeline (Bronze → Silver → Gold)
# Task 2: Run QA Suite (validate all data)
# Task 3: Send Notifications (email on success/failure)
```

#### Step 6: Deploy to Production

```bash
# Deploy to production
databricks bundle deploy -t prod

# Run production orchestrator
databricks bundle run ecommerce_orchestrator -t prod
```

#### Step 7: Monitor Pipeline

```bash
# List pipeline events
databricks pipelines list-events <pipeline-id>

# Get pipeline status
databricks pipelines get <pipeline-id>

# View job runs
databricks runs list --job-id <job-id>
```

---

### Option 3: CI/CD with GitHub Actions

#### Step 1: Set Up Git Repository

```bash
# Initialize git repo
cd ecommerce_project
git init
git add .
git commit -m "Initial commit: E-Commerce medallion automation"

# Create GitHub repository and push
git remote add origin https://github.com/your-username/ecommerce-data-platform.git
git push -u origin main
```

#### Step 2: Configure GitHub Secrets

Go to: **GitHub Repo → Settings → Secrets and variables → Actions**

Add these secrets:
| Secret | Value |
|--------|-------|
| `DATABRICKS_HOST` | Your workspace URL (e.g., `https://your-workspace.databricks.com`) |
| `DATABRICKS_TOKEN` | Your Databricks personal access token |
| `SLACK_WEBHOOK` | (Optional) Slack webhook for notifications |

#### Step 3: Push to Deploy

```bash
# Create develop branch
git checkout -b develop
git push origin develop
# → Triggers deploy to dev environment

# Merge to main for production
git checkout main
git merge develop
git push origin main
# → Triggers deploy to production + run orchestrator
```

---

## 🧪 Quality Assurance Suite

### Standard QA Suite (E-Commerce QA Suite.ipynb) — 40+ Tests

| Category | Test Count | Examples |
|----------|-----------|----------|
| **Schema Validation** | 6 | Bronze/Silver/Gold schemas exist, tables have data |
| **Data Completeness** | 4+ | Critical columns not all NULL, expected quality issues |
| **Data Quality** | 8+ | Email not NULL, status standardized, amounts positive, prices positive |
| **Data Consistency** | 4+ | Referential integrity (orders↔users, items↔orders, items↔products, payments↔orders) |
| **Anomaly Detection** | 2+ | No extreme outliers, consistent data volume |
| **Data Freshness** | 3+ | Recent orders exist, recent user activity, Gold layer populated |

### Comprehensive QA Suite (QA Test Suite - Comprehensive Data Validation.ipynb) — 180+ Tests

| # | Category | Test Count | Key Validations |
|---|----------|-----------|-----------------|
| 1 | **Schema Validation** | 30 | Column existence, data types, nullable constraints, FK relationships |
| 2 | **Data Quality** | 40 | Completeness (95-99%), accuracy, validity, uniqueness, timeliness |
| 3 | **Transformation Logic** | 35 | Bronze→Silver counts, type conversions, aggregation accuracy |
| 4 | **Business Rules** | 20 | Orders need payments, delivered needs completed payment, no overpayments |
| 5 | **Data Reconciliation** | 15+ | Row counts, sum matching, cross-layer consistency |
| 6 | **Performance** | 10+ | Query execution time, data volume scaling, partition efficiency |
| 7 | **Security & Compliance** | 10+ | PII data masking, access control, audit trails |
| 8 | **Integration** | 15+ | Cross-domain joins, multi-table consistency |
| 9 | **Edge Cases** | 25+ | NULLs, special characters, boundaries, leap years |
| 10 | **Regression** | 10+ | Historical comparison, baseline validation |
| 11 | **Idempotency** | 10+ | Re-run safety, duplicate processing, incremental load |

### Viewing QA Results

```sql
-- Latest test results
SELECT * 
FROM gold_customer_analytics.qa_test_results 
WHERE timestamp >= current_date()
ORDER BY timestamp DESC;

-- Summary by category
SELECT category, status, COUNT(*) as test_count
FROM gold_customer_analytics.qa_test_results
WHERE timestamp >= current_date()
GROUP BY category, status;

-- Failed tests (critical)
SELECT test_name, category, error_message
FROM gold_customer_analytics.qa_test_results
WHERE status = 'FAILED' AND severity = 'CRITICAL'
ORDER BY timestamp DESC;

-- Daily pass rate summary
CREATE OR REPLACE VIEW qa_daily_summary AS
SELECT 
    DATE(timestamp) as test_date,
    COUNT(*) as total_tests,
    SUM(CASE WHEN status = 'PASSED' THEN 1 ELSE 0 END) as passed,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed,
    ROUND(100.0 * SUM(CASE WHEN status = 'PASSED' THEN 1 ELSE 0 END) / COUNT(*), 2) as pass_rate
FROM gold_customer_analytics.qa_test_results
GROUP BY DATE(timestamp)
ORDER BY test_date DESC;
```

### Exit Codes
* **0** - All critical tests passed (pipeline continues)
* **1** - Critical failures detected (pipeline fails, alerts sent)

---

## ⚡ Pipeline Triggers

### Automatic Triggers

1. **Continuous Mode** (Production):
   * Pipeline runs continuously
   * Processes new data immediately
   * Best for real-time requirements

2. **Scheduled Mode** (Dev/Staging):
   * Runs on cron schedule
   * Dev: Daily at 2 AM UTC (PAUSED by default)
   * Staging: Daily at 3 AM UTC
   * Prod: Daily at 1 AM UTC

3. **File Arrival Trigger**:
   ```python
   file_arrival:
     url: s3://your-bucket/ecommerce-landing/
     min_time_between_triggers_seconds: 60
   ```

4. **API Trigger**:
   ```bash
   curl -X POST \
     -H "Authorization: Bearer $DATABRICKS_TOKEN" \
     https://<workspace>.databricks.com/api/2.1/jobs/run-now \
     -d '{"job_id": <job_id>}'
   ```

### Manual Trigger

```bash
# Via CLI
databricks bundle run ecommerce_orchestrator -t prod

# Via UI
# Navigate to Jobs → E-Commerce Data Orchestrator → Run Now
```

---

## 📊 Monitoring & Observability

### Pipeline Monitoring

* **Event Logs**: Track pipeline runs, data quality metrics, errors
* **Data Quality Dashboard**: View expectation pass/fail rates
* **Lineage**: Trace data from source to gold tables in Unity Catalog

### Key SQL Queries for Monitoring

```sql
-- Check row counts across layers
SELECT 'Bronze' as layer, COUNT(*) as row_count FROM bronze_users.user_raw
UNION ALL
SELECT 'Silver', COUNT(*) FROM silver_users.users
UNION ALL
SELECT 'Gold', COUNT(*) FROM gold_customer_analytics.customer_ltv;

-- Check data quality expectation results
SELECT * 
FROM information_schema.table_properties 
WHERE property_name LIKE '%quality%';

-- Monitor data freshness
SELECT MAX(order_timestamp) as latest_order,
       MIN(order_timestamp) as oldest_order
FROM silver_orders.orders;
```

### Alerts

* Email notifications on pipeline/job failures (`data-engineering@company.com`)
* Slack/Teams webhooks (configure in databricks.yml)
* PagerDuty integration for critical failures

---

## 🔧 Configuration

### Environment Variables

Edit `databricks.yml` to customize:

```yaml
variables:
  catalog_name: "your_catalog"           # Unity Catalog
  landing_zone_path: "s3://your-bucket/" # Data source
  checkpoint_path: "/dbfs/checkpoints/"   # Streaming state
```

### Pipeline Settings

```yaml
resources:
  pipelines:
    ecommerce_pipeline:
      continuous: true              # Continuous vs. triggered
      development: false            # Dev mode (no production tables)
      photon: true                  # Enable Photon acceleration
      channel: "CURRENT"            # Runtime channel
```

### Compute Configuration

```yaml
clusters:
  - label: default
    autoscale:
      min_workers: 1
      max_workers: 10
    node_type_id: "i3.xlarge"      # AWS (recommended)
    # node_type_id: "Standard_DS3_v2"  # Azure
    # machine_type_id: "n1-standard-4"  # GCP
```

---

## 🛠️ Troubleshooting

### Pipeline Failures

```bash
# View pipeline logs
databricks pipelines get <pipeline-id>

# View specific update
databricks pipelines get-update <pipeline-id> <update-id>

# List all pipeline events
databricks pipelines list-events <pipeline-id>
```

### QA Test Failures

```sql
-- View all failed tests
SELECT *
FROM gold_customer_analytics.qa_test_results
WHERE status IN ('FAILED', 'ERROR')
  AND severity = 'ERROR'
  AND timestamp >= current_date()
ORDER BY timestamp DESC;

-- View by category
SELECT category, COUNT(*) as failures
FROM gold_customer_analytics.qa_test_results
WHERE status = 'FAILED'
GROUP BY category;
```

### Common Issues

1. **Schema Evolution Errors**: Check `cloudFiles.schemaEvolutionMode` setting (should be `addNewColumns`)
2. **Checkpoint Issues**: Clear checkpoint path and restart the pipeline
3. **Permission Errors**: Verify Unity Catalog grants for the service principal
4. **OOM Errors**: Increase cluster size or optimize queries with partitioning
5. **Notebook Import Issues**: Ensure `.py` files are imported with `--format SOURCE` flag
6. **Bundle Validation Errors**: Run `databricks bundle validate` to identify configuration issues

---

## 💡 Key Design Patterns

| Pattern | Implementation |
|---------|---------------|
| **Streaming Ingestion** | Auto Loader with `cloudFiles` format for incremental file discovery |
| **Schema Evolution** | `cloudFiles.schemaEvolutionMode = "addNewColumns"` for flexible schema changes |
| **Data Quality** | DLT `@dlt.expect_or_drop`, `@dlt.expect_or_fail`, `@dlt.expect` decorators |
| **Z-Order Optimization** | Strategic z-ordering on key columns (user_id, order_id, product_id) |
| **Photon Acceleration** | Enabled via `photon: true` for performance optimization |
| **Multi-Cloud** | Configuration examples for AWS (i3.xlarge), Azure (Standard_DS3_v2), GCP (n1-standard-4) |
| **Null Handling** | `COALESCE(col, default_value)` pattern throughout Silver transformations |
| **Case Standardization** | `lower()`, `upper()`, `initcap()` for consistent text formatting |
| **Lineage Tracking** | Audit columns `_ingestion_timestamp` and `_source_file` on every Bronze table |

---

## 📚 Additional Resources

* [Databricks Asset Bundles Documentation](https://docs.databricks.com/dev-tools/bundles/)
* [Lakeflow Spark Declarative Pipelines (DLT)](https://docs.databricks.com/delta-live-tables/)
* [Auto Loader Guide](https://docs.databricks.com/ingestion/auto-loader/)
* [Unity Catalog Best Practices](https://docs.databricks.com/data-governance/unity-catalog/)
* [Databricks CLI Guide](https://docs.databricks.com/dev-tools/cli/index.html)
* [GitHub Actions for Databricks](https://docs.databricks.com/dev-tools/ci-cd/github-actions.html)

---

## 📝 License

MIT License - Feel free to use and modify for your projects.

---

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Run QA suite locally
5. Submit a pull request

---

## 📧 Contact

For questions or support, reach out to: data-engineering@company.com