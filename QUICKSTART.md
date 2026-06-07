# 🚀 Quick Start Guide - E-Commerce Automation

Get your automated data platform running in 10 minutes!

---

## 🎯 Option 1: Test with Current Sample Data (Easiest)

Since you already have sample data in static tables, let's set up automation:

### Step 1: Run the QA Suite Manually

1. Open the [E-Commerce QA Suite](#notebook-2572298230907286) notebook
2. Click "Run All" to test your current data
3. Review the results - you should see a comprehensive test report

### Step 2: Create a Simple Orchestration Job

```bash
# Using Databricks CLI
databricks jobs create --json '{
  "name": "E-Commerce Daily QA Check",
  "tasks": [
    {
      "task_key": "qa_suite",
      "notebook_task": {
        "notebook_path": "/Users/swapnilchhabilwad4@gmail.com/ecommerce_project/E-Commerce QA Suite"
      },
      "new_cluster": {
        "spark_version": "15.4.x-scala2.12",
        "node_type_id": "i3.xlarge",
        "num_workers": 2
      }
    }
  ],
  "schedule": {
    "quartz_cron_expression": "0 0 9 * * ?",
    "timezone_id": "UTC"
  }
}'
```

Or create via UI:
1. Go to **Workflows** → **Jobs** → **Create Job**
2. Add task: E-Commerce QA Suite notebook
3. Set schedule: Daily at 9 AM
4. Click **Create**

### Step 3: Test the Job

1. Click **Run Now** on your new job
2. Monitor the execution
3. Check the QA results in the notebook output

**Done!** Your QA suite now runs automatically every day. ✅

---

## 🎯 Option 2: Full Automation with Streaming Pipeline

For incremental/streaming data processing:

### Step 1: Export Sample Data to Cloud Storage

```python
# Run this in a notebook to export your data
for schema in ["bronze_users", "bronze_orders", "bronze_products"]:
    tables = spark.sql(f"SHOW TABLES IN {schema}").collect()
    for table in tables:
        table_name = table.tableName
        df = spark.table(f"{schema}.{table_name}")
        
        # Export to JSON (simulating landing zone)
        output_path = f"/tmp/ecommerce_landing/{table_name}/"
        df.write.mode("overwrite").json(output_path)
        print(f"✅ Exported {schema}.{table_name} to {output_path}")
```

### Step 2: Configure and Deploy Pipeline

1. Navigate to the [E-Commerce Medallion Pipeline](#pipeline-3d227e30-b46f-4919-9e5a-971a99471708)
2. Click **Settings**
3. Add the pipeline notebook: `E-Commerce Pipeline Code`
4. Set target catalog: `main`
5. Click **Create**

### Step 3: Run the Pipeline

1. Click **Start** on the pipeline
2. Monitor the flow: Bronze → Silver → Gold
3. Check data quality expectations

### Step 4: Set Up Full Orchestration

**Using Databricks Asset Bundles (Recommended):**

```bash
# Install Databricks CLI
pip install databricks-cli

# Navigate to project
cd /Workspace/Users/swapnilchhabilwad4@gmail.com/ecommerce_project

# Validate configuration
databricks bundle validate -t dev

# Deploy everything (pipeline + QA job)
databricks bundle deploy -t dev

# Run the orchestrator
databricks bundle run ecommerce_orchestrator -t dev
```

This creates:
* ✅ Lakeflow Spark Declarative Pipeline with streaming
* ✅ Orchestration job: Pipeline → QA Suite → Notifications
* ✅ Automatic scheduling
* ✅ Email alerts on failures

**Done!** Full automation is now active. 🎉

---

## 🎯 Option 3: CI/CD with GitHub Actions

### Step 1: Set Up Git Repository

```bash
# Initialize git repo
git init
git add .
git commit -m "Initial commit: E-Commerce automation"

# Create GitHub repository and push
git remote add origin https://github.com/your-username/ecommerce-data-platform.git
git push -u origin main
```

### Step 2: Configure GitHub Secrets

Go to: **GitHub Repo → Settings → Secrets and variables → Actions**

Add:
* `DATABRICKS_HOST` = Your workspace URL (e.g., `https://your-workspace.databricks.com`)
* `DATABRICKS_TOKEN` = Your personal access token
* `SLACK_WEBHOOK` (optional) = For notifications

### Step 3: Push to Deploy

```bash
# Any push to develop = Deploy to Dev
git checkout -b develop
git push origin develop

# Any push to main = Deploy to Production
git checkout main
git merge develop
git push origin main
```

**Done!** Every code push now triggers automated deployment and testing. 🚀

---

## 📝 What You Just Created

### ✅ Automated Components

1. **QA Suite** - 40+ automated tests covering:
   * Schema validation
   * Data completeness
   * Data quality rules
   * Business logic validation
   * Anomaly detection
   * Freshness checks

2. **Streaming Pipeline** - Incremental processing:
   * Auto Loader for new file detection
   * Bronze: Raw ingestion with schema evolution
   * Silver: Cleaning with data quality expectations
   * Gold: Pre-computed analytics

3. **CI/CD Pipeline** - Automated deployment:
   * GitHub Actions workflow
   * Multi-environment support (dev/staging/prod)
   * Automated testing on every commit
   * Rollback on failures

4. **Orchestration Job** - End-to-end workflow:
   * Task 1: Run pipeline update
   * Task 2: Run QA suite
   * Task 3: Send notifications
   * Automatic scheduling
   * Failure alerts

### ⚡ Triggers

**Your pipeline now runs automatically when:**

1. **New data arrives** in landing zone
2. **Schedule triggers** (daily/hourly/custom)
3. **Manual trigger** via UI or API
4. **Code changes** pushed to Git (CI/CD)
5. **File arrival trigger** (optional)

---

## 📊 Monitoring Your Automation

### View QA Results

```sql
-- Latest test results
SELECT * 
FROM gold_customer_analytics.qa_test_results 
WHERE timestamp >= current_date()
ORDER BY timestamp DESC;

-- Summary by category
SELECT 
    category,
    COUNT(*) as total_tests,
    SUM(CASE WHEN status = 'PASSED' THEN 1 ELSE 0 END) as passed,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) as failed
FROM gold_customer_analytics.qa_test_results
WHERE timestamp >= current_date()
GROUP BY category;
```

### View Pipeline Status

1. Go to **Data Engineering → Lakeflow Pipelines**
2. Click on **E-Commerce Medallion Pipeline**
3. View:
   * Data flow graph
   * Expectations (pass/fail rates)
   * Event logs
   * Data quality metrics

### View Job Runs

1. Go to **Workflows → Jobs**
2. Click on **E-Commerce Data Orchestrator**
3. View:
   * Run history
   * Task execution times
   * Logs and errors
   * Success/failure trends

---

## 🔧 Customization Tips

### Add More Quality Tests

Edit the [E-Commerce QA Suite](#notebook-2572298230907286) notebook:

```python
# Add custom test
run_test(
    "Custom Business Rule",
    "Quality",
    """SELECT COUNT(*) as cnt 
       FROM silver_orders.orders 
       WHERE total_amount > 10000 AND status = 'pending'""",
    lambda df: df.first().cnt == 0  # Expect 0 large pending orders
)
```

### Change Schedule

Edit `databricks.yml`:

```yaml
jobs:
  ecommerce_orchestrator:
    schedule:
      quartz_cron_expression: "0 0 */6 * * ?"  # Every 6 hours
      timezone_id: "America/New_York"
```

### Add Notifications

Edit `databricks.yml`:

```yaml
jobs:
  ecommerce_orchestrator:
    email_notifications:
      on_failure:
        - your-email@company.com
      on_success:
        - team-email@company.com
```

---

## 🎓 Next Steps

1. **Add more domains** - Extend to shipments, payments, reviews
2. **Create dashboards** - Visualize QA metrics and data quality trends
3. **Set up alerts** - PagerDuty, Slack, Teams webhooks
4. **Add ML models** - Train on gold layer data
5. **Implement CDC** - Handle updates/deletes with APPLY CHANGES INTO
6. **Set up data lineage** - Track data flow end-to-end
7. **Create data catalog** - Document tables with AI-generated descriptions

---

## ❓ Troubleshooting

### QA Tests Failing?

```sql
-- Check which tests failed
SELECT test_name, category, error
FROM gold_customer_analytics.qa_test_results
WHERE status = 'FAILED' AND timestamp >= current_date();
```

### Pipeline Not Starting?

* Check compute permissions
* Verify source paths exist
* Check Unity Catalog grants

### Job Failing?

* View job run logs in UI
* Check cluster size and configuration
* Verify notebook paths are correct

---

## 📚 Resources

* [Full Documentation](README.md)
* [Pipeline Code Notebook](#notebook-2572298230907289)
* [QA Suite Notebook](#notebook-2572298230907286)
* [Sample Data Notebook](#notebook-448867897415273)
* [Databricks Documentation](https://docs.databricks.com/)

---

**Questions?** Check the main [README.md](README.md) or Databricks documentation.

**Ready to go!** 🚀 Your E-Commerce data platform is now fully automated.