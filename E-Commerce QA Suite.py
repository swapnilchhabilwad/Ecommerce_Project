# Databricks notebook source
# DBTITLE 1,QA Suite Overview
# MAGIC %md
# MAGIC # 🧪 E-Commerce Data Quality Suite
# MAGIC
# MAGIC Automated data quality checks for the Medallion Architecture:
# MAGIC
# MAGIC ## Test Categories
# MAGIC 1. **Schema Validation** - Verify table schemas and data types
# MAGIC 2. **Data Completeness** - Check for required fields and null values
# MAGIC 3. **Data Quality** - Validate business rules and constraints
# MAGIC 4. **Data Freshness** - Monitor data recency
# MAGIC 5. **Data Consistency** - Cross-layer validation
# MAGIC 6. **Anomaly Detection** - Identify unusual patterns
# MAGIC
# MAGIC ## Exit Codes
# MAGIC * `0` - All tests passed
# MAGIC * `1` - One or more tests failed
# MAGIC
# MAGIC ---

# COMMAND ----------

# DBTITLE 1,Initialize QA Framework
from pyspark.sql.functions import *  # Import all Spark SQL functions for DataFrame operations
from datetime import datetime, timedelta  # Import datetime utilities for timestamping test results
import json  # Import json for potential serialization of results

# QA Test Results Storage
qa_results = []  # List to store results of each QA test

def run_test(test_name, test_category, query, expected_condition, severity="ERROR"):
    """
    Run a data quality test and store results
    
    Args:
        test_name: Name of the test
        test_category: Category (Schema, Completeness, Quality, etc.)
        query: SQL query or DataFrame operation
        expected_condition: Function that returns True if test passes
        severity: ERROR (fail pipeline) or WARNING (log only)
    """
    try:
        result = spark.sql(query) if isinstance(query, str) else query  # Execute SQL query or use DataFrame directly
        passed = expected_condition(result)  # Evaluate if test passes using provided condition
        
        qa_results.append({
            "timestamp": datetime.now().isoformat(),  # Record current timestamp for the test result
            "test_name": test_name,  # Store the name of the test
            "category": test_category,  # Store the category of the test
            "status": "PASSED" if passed else "FAILED",  # Indicate if test passed or failed
            "severity": severity,  # Store severity level (ERROR or WARNING)
            "details": result.collect()[0] if result.count() > 0 else None  # Store result details if available
        })
        
        status_icon = "✅" if passed else "❌"  # Choose icon based on test result
        print(f"{status_icon} {test_category} | {test_name}: {'PASSED' if passed else 'FAILED'}")  # Print test outcome
        
        return passed  # Return whether test passed
    except Exception as e:
        qa_results.append({
            "timestamp": datetime.now().isoformat(),  # Record timestamp for error
            "test_name": test_name,  # Store test name for error
            "category": test_category,  # Store category for error
            "status": "ERROR",  # Indicate error status
            "severity": severity,  # Store severity level
            "error": str(e)  # Store error message
        })
        print(f"❌ {test_category} | {test_name}: ERROR - {str(e)}")  # Print error message
        return False  # Return False to indicate test did not pass

print("✓ QA Framework initialized")  # Indicate that QA framework setup is complete

# COMMAND ----------

# DBTITLE 1,Bronze Layer Tests
# MAGIC %md
# MAGIC ## 🥉 Bronze Layer Quality Checks
# MAGIC
# MAGIC Validating raw data ingestion and basic quality metrics

# COMMAND ----------

# DBTITLE 1,Bronze - Schema Validation
print("\n🔍 BRONZE LAYER - Schema Validation\n" + "="*50)  # Print section header for bronze layer schema validation

# Test: All bronze schemas exist
run_test(
    "Bronze Schemas Exist",  # Name of the test
    "Schema",  # Test category
    "SHOW SCHEMAS LIKE 'bronze_%'",  # SQL query to list all bronze schemas
    lambda df: df.count() == 6  # Check if there are exactly 6 bronze schemas
)

# Test: Each bronze schema has 5 tables
for schema in ["bronze_users", "bronze_orders", "bronze_products", "bronze_payments", "bronze_shipments", "bronze_reviews"]:
    run_test(
        f"{schema} Table Count",  # Name of the test for each schema
        "Schema",  # Test category
        f"SHOW TABLES IN {schema}",  # SQL query to list tables in the schema
        lambda df: df.count() == 5  # Check if there are exactly 5 tables in the schema
    )

# Test: Key tables have data
run_test(
    "bronze_users.user_raw has data",  # Name of the test
    "Schema",  # Test category
    "SELECT COUNT(*) as cnt FROM bronze_users.user_raw",  # SQL query to count rows in user_raw table
    lambda df: df.first().cnt > 0  # Check if user_raw table has at least one row
)

run_test(
    "bronze_orders.orders_raw has data",  # Name of the test
    "Schema",  # Test category
    "SELECT COUNT(*) as cnt FROM bronze_orders.orders_raw",  # SQL query to count rows in orders_raw table
    lambda df: df.first().cnt > 0  # Check if orders_raw table has at least one row
)

# COMMAND ----------

# DBTITLE 1,Bronze - Data Completeness
print("\n🔍 BRONZE LAYER - Data Completeness\n" + "="*50)  # Print section header for bronze layer data completeness checks

# Test: Critical columns should not be all NULL
run_test(
    "user_raw.user_id not all NULL",  # Name of the test to check user_id completeness
    "Completeness",  # Test category for completeness
    "SELECT COUNT(*) as cnt FROM bronze_users.user_raw WHERE user_id IS NOT NULL",  # SQL query to count non-null user_id values
    lambda df: df.first().cnt > 0  # Pass if at least one user_id is not null
)

run_test(
    "orders_raw.order_id not all NULL",  # Name of the test to check order_id completeness
    "Completeness",  # Test category for completeness
    "SELECT COUNT(*) as cnt FROM bronze_orders.orders_raw WHERE order_id IS NOT NULL",  # SQL query to count non-null order_id values
    lambda df: df.first().cnt > 0  # Pass if at least one order_id is not null
)

run_test(
    "products_raw.product_id not all NULL",  # Name of the test to check product_id completeness
    "Completeness",  # Test category for completeness
    "SELECT COUNT(*) as cnt FROM bronze_products.products_raw WHERE product_id IS NOT NULL",  # SQL query to count non-null product_id values
    lambda df: df.first().cnt > 0  # Pass if at least one product_id is not null
)

# Test: Check for expected quality issues in bronze (this should PASS because bronze SHOULD have issues)
run_test(
    "Bronze has expected quality issues",  # Name of the test to check for expected quality issues
    "Quality",  # Test category for quality
    "SELECT COUNT(*) as cnt FROM bronze_users.user_raw WHERE email IS NULL OR last_name IS NULL",  # SQL query to count rows with missing email or last_name
    lambda df: df.first().cnt > 0,  # Pass if there are rows with missing values (bronze layer is expected to have issues)
    severity="WARNING"  # Set severity to WARNING since bronze issues are expected
)

# COMMAND ----------

# DBTITLE 1,Silver Layer Tests
# MAGIC %md
# MAGIC ## 🥈 Silver Layer Quality Checks
# MAGIC
# MAGIC Validating cleaned and transformed data

# COMMAND ----------

# DBTITLE 1,Silver - Schema Validation
print("\n🔍 SILVER LAYER - Schema Validation\n" + "="*50)  # Print section header for silver layer schema validation

# Test: All silver schemas exist
run_test(
    "Silver Schemas Exist",  # Name of the test to check silver schemas existence
    "Schema",  # Test category for schema validation
    "SHOW SCHEMAS LIKE 'silver_%'",  # SQL query to list all silver schemas
    lambda df: df.count() == 6  # Pass if there are exactly 6 silver schemas
)

# Test: Silver tables have data
for schema, table in [  # Iterate through each silver schema and its key table
    ("silver_users", "users"),  # Silver users table
    ("silver_orders", "orders"),  # Silver orders table
    ("silver_products", "products"),  # Silver products table
    ("silver_payments", "payment_transactions"),  # Silver payment transactions table
    ("silver_shipments", "shipment_tracking"),  # Silver shipment tracking table
    ("silver_reviews", "reviews")  # Silver reviews table
]:
    run_test(
        f"{schema}.{table} has data",  # Name of the test for each table
        "Schema",  # Test category for schema validation
        f"SELECT COUNT(*) as cnt FROM {schema}.{table}",  # SQL query to count rows in the table
        lambda df: df.first().cnt > 0  # Pass if the table has at least one row
    )

# COMMAND ----------

# DBTITLE 1,Silver - Data Quality Rules
print("\n🔍 SILVER LAYER - Data Quality Rules\n" + "="*50)  # Print section header for silver layer data quality checks

# Test: No NULL in critical fields after cleaning
run_test(
    "Silver users.email not NULL",  # Name of the test to check email completeness
    "Quality",  # Test category for quality validation
    "SELECT COUNT(*) as cnt FROM silver_users.users WHERE email IS NULL",  # SQL query to count rows with NULL email
    lambda df: df.first().cnt == 0  # Pass if no rows have NULL email
)

run_test(
    "Silver users.last_name not NULL",  # Name of the test to check last_name completeness
    "Quality",  # Test category for quality validation
    "SELECT COUNT(*) as cnt FROM silver_users.users WHERE last_name IS NULL",  # SQL query to count rows with NULL last_name
    lambda df: df.first().cnt == 0  # Pass if no rows have NULL last_name
)

# Test: Data standardization
run_test(
    "Silver users.status standardized (lowercase)",  # Name of the test to check status standardization
    "Quality",  # Test category for quality validation
    "SELECT COUNT(*) as cnt FROM silver_users.users WHERE status != lower(status)",  # SQL query to count rows where status is not lowercase
    lambda df: df.first().cnt == 0  # Pass if all status values are lowercase
)

run_test(
    "Silver users.country_code standardized (uppercase)",  # Name of the test to check country_code standardization
    "Quality",  # Test category for quality validation
    "SELECT COUNT(*) as cnt FROM silver_users.users WHERE country_code != upper(country_code)",  # SQL query to count rows where country_code is not uppercase
    lambda df: df.first().cnt == 0  # Pass if all country_code values are uppercase
)

# Test: Valid gender values
run_test(
    "Silver user_profiles.gender valid values",  # Name of the test to check valid gender values
    "Quality",  # Test category for quality validation
    "SELECT COUNT(*) as cnt FROM silver_users.user_profiles WHERE gender NOT IN ('Male', 'Female', 'Other')",  # SQL query to count rows with invalid gender values
    lambda df: df.first().cnt == 0  # Pass if all gender values are valid
)

# Test: Order amounts are positive
run_test(
    "Silver orders.total_amount >= 0",  # Name of the test to check positive order amounts
    "Quality",  # Test category for quality validation
    "SELECT COUNT(*) as cnt FROM silver_orders.orders WHERE total_amount < 0",  # SQL query to count rows with negative total_amount
    lambda df: df.first().cnt == 0  # Pass if all order amounts are non-negative
)

# Test: Product prices are positive
run_test(
    "Silver products.price >= 0",  # Name of the test to check positive product prices
    "Quality",  # Test category for quality validation
    "SELECT COUNT(*) as cnt FROM silver_products.products WHERE price < 0",  # SQL query to count rows with negative price
    lambda df: df.first().cnt == 0  # Pass if all product prices are non-negative
)

# COMMAND ----------

# DBTITLE 1,Silver - Data Consistency
print("\n🔍 SILVER LAYER - Data Consistency\n" + "="*50)  # Print section header for silver layer data consistency checks

# Test: Referential integrity - orders reference valid users
run_test(
    "Orders reference valid users",  # Name of the test to check if orders reference valid users
    "Consistency",  # Test category for consistency validation
    """SELECT COUNT(*) as cnt 
       FROM silver_orders.orders o 
       LEFT JOIN silver_users.users u ON o.user_id = u.user_id 
       WHERE u.user_id IS NULL""",  # SQL query to find orders with invalid user references
    lambda df: df.first().cnt == 0  # Pass if no orders reference missing users
)

# Test: Order items reference valid orders
run_test(
    "Order items reference valid orders",  # Name of the test to check if order items reference valid orders
    "Consistency",  # Test category for consistency validation
    """SELECT COUNT(*) as cnt 
       FROM silver_orders.order_items oi 
       LEFT JOIN silver_orders.orders o ON oi.order_id = o.order_id 
       WHERE o.order_id IS NULL""",  # SQL query to find order items with invalid order references
    lambda df: df.first().cnt == 0  # Pass if all order items reference existing orders
)

# Test: Order items reference valid products
run_test(
    "Order items reference valid products",  # Name of the test to check if order items reference valid products
    "Consistency",  # Test category for consistency validation
    """SELECT COUNT(*) as cnt 
       FROM silver_orders.order_items oi 
       LEFT JOIN silver_products.products p ON oi.product_id = p.product_id 
       WHERE p.product_id IS NULL""",  # SQL query to find order items with invalid product references
    lambda df: df.first().cnt == 0  # Pass if all order items reference existing products
)

# Test: Payment transactions reference valid orders
run_test(
    "Payments reference valid orders",  # Name of the test to check if payments reference valid orders
    "Consistency",  # Test category for consistency validation
    """SELECT COUNT(*) as cnt 
       FROM silver_payments.payment_transactions pt 
       LEFT JOIN silver_orders.orders o ON pt.order_id = o.order_id 
       WHERE o.order_id IS NULL""",  # SQL query to find payments with invalid order references
    lambda df: df.first().cnt == 0  # Pass if all payments reference existing orders
)

# COMMAND ----------

# DBTITLE 1,Gold Layer Tests
# MAGIC %md
# MAGIC ## 🥇 Gold Layer Quality Checks
# MAGIC
# MAGIC Validating analytics-ready aggregated data

# COMMAND ----------

# DBTITLE 1,Gold - Schema Validation
print("\n🔍 GOLD LAYER - Schema Validation\n" + "="*50)  # Print section header for gold layer schema validation

# Test: All gold schemas exist
run_test(
    "Gold Schemas Exist",  # Name of the test to check gold schemas existence
    "Schema",  # Test category for schema validation
    "SHOW SCHEMAS LIKE 'gold_%'",  # SQL query to list all gold schemas
    lambda df: df.count() == 6  # Pass if there are exactly 6 gold schemas
)

# Test: Key analytics tables have data
for schema, table in [  # Iterate through each gold schema and its key analytics table
    ("gold_customer_analytics", "customer_ltv"),  # Gold customer analytics table
    ("gold_sales_analytics", "daily_sales"),  # Gold sales analytics table
    ("gold_product_analytics", "product_popularity"),  # Gold product analytics table
    ("gold_payment_analytics", "payment_success_rates"),  # Gold payment analytics table
    ("gold_logistics_analytics", "delivery_performance"),  # Gold logistics analytics table
    ("gold_feedback_analytics", "review_sentiment")  # Gold feedback analytics table
]:
    run_test(
        f"{schema}.{table} has data",  # Name of the test for each table
        "Schema",  # Test category for schema validation
        f"SELECT COUNT(*) as cnt FROM {schema}.{table}",  # SQL query to count rows in the table
        lambda df: df.first().cnt > 0  # Pass if the table has at least one row
    )

# COMMAND ----------

# DBTITLE 1,Gold - Business Logic Validation
print("\n🔍 GOLD LAYER - Business Logic Validation\n" + "="*50)  # Print section header for gold layer business logic validation

# Test: Customer LTV calculations are reasonable
run_test(
    "Customer LTV >= 0",  # Name of the test to check non-negative LTV
    "Quality",  # Test category for quality validation
    "SELECT COUNT(*) as cnt FROM gold_customer_analytics.customer_ltv WHERE lifetime_value < 0",  # SQL query to count customers with negative LTV
    lambda df: df.first().cnt == 0  # Pass if no customer has negative LTV
)

run_test(
    "Customer avg_order_value reasonable",  # Name of the test to check avg_order_value logic
    "Quality",  # Test category for quality validation
    """SELECT COUNT(*) as cnt 
       FROM gold_customer_analytics.customer_ltv 
       WHERE avg_order_value > lifetime_value AND total_orders > 1""",  # SQL query to find customers where avg_order_value exceeds LTV (should not happen if >1 order)
    lambda df: df.first().cnt == 0  # Pass if no such customer exists
)

# Test: Daily sales aggregations
run_test(
    "Daily sales amounts >= 0",  # Name of the test to check non-negative daily sales
    "Quality",  # Test category for quality validation
    "SELECT COUNT(*) as cnt FROM gold_sales_analytics.daily_sales WHERE total_revenue < 0",  # SQL query to count days with negative revenue
    lambda df: df.first().cnt == 0  # Pass if all daily sales are non-negative
)

# Test: Product popularity metrics
run_test(
    "Product total_units_sold >= 0",  # Name of the test to check non-negative units sold
    "Quality",  # Test category for quality validation
    "SELECT COUNT(*) as cnt FROM gold_product_analytics.product_popularity WHERE total_units_sold < 0",  # SQL query to count products with negative units sold
    lambda df: df.first().cnt == 0  # Pass if all products have non-negative units sold
)

# Test: Review sentiment categories
run_test(
    "Review sentiment valid values",  # Name of the test to check valid sentiment values
    "Quality",  # Test category for quality validation
    "SELECT COUNT(*) as cnt FROM gold_feedback_analytics.review_sentiment WHERE sentiment NOT IN ('Positive', 'Neutral', 'Negative')",  # SQL query to count reviews with invalid sentiment values
    lambda df: df.first().cnt == 0  # Pass if all sentiment values are valid
)

# COMMAND ----------

# DBTITLE 1,Gold - Anomaly Detection
print("\n🔍 GOLD LAYER - Anomaly Detection\n" + "="*50)  # Print section header for gold layer anomaly detection

# Test: Detect unusually high order values (potential data issues)
run_test(
    "No extreme outlier orders",  # Name of the test to check for extreme outlier orders
    "Anomaly",  # Test category for anomaly detection
    """SELECT COUNT(*) as cnt 
       FROM gold_sales_analytics.daily_sales 
       WHERE total_revenue > (SELECT AVG(total_revenue) * 10 FROM gold_sales_analytics.daily_sales)""",  # SQL query to count days with total_revenue > 10x average (potential outlier)
    lambda df: df.first().cnt == 0,  # Pass if no such outlier exists
    severity="WARNING"  # Set severity to WARNING since this is an anomaly check
)

# Test: Check for sudden drops in data volume
run_test(
    "Consistent data volume",  # Name of the test to check for consistent data volume
    "Anomaly",  # Test category for anomaly detection
    """SELECT COUNT(*) as cnt 
       FROM gold_sales_analytics.daily_sales 
       WHERE order_count < (SELECT AVG(order_count) * 0.1 FROM gold_sales_analytics.daily_sales)""",  # SQL query to count days with order_count < 10% of average (potential data drop)
    lambda df: df.first().cnt == 0,  # Pass if no such drop exists
    severity="WARNING"  # Set severity to WARNING since this is an anomaly check
)

# COMMAND ----------

# DBTITLE 1,Data Freshness Tests
# MAGIC %md
# MAGIC ## ⏰ Data Freshness Checks
# MAGIC
# MAGIC Monitor data recency and SLA compliance

# COMMAND ----------

# DBTITLE 1,Freshness - Recent Data Validation
print("\n🔍 DATA FRESHNESS VALIDATION\n" + "="*50)  # Print section header for data freshness validation

# Test: Orders data is recent (within last 30 days for this sample)
run_test(
    "Recent orders exist",  # Name of the test to check for recent orders
    "Freshness",  # Test category for freshness validation
    "SELECT COUNT(*) as cnt FROM silver_orders.orders WHERE order_timestamp >= date_sub(current_date(), 30)",  # SQL query to count orders from last 30 days
    lambda df: df.first().cnt > 0,  # Pass if at least one recent order exists
    severity="WARNING"  # Set severity to WARNING since freshness issues may not be critical
)

# Test: User activity is recent
run_test(
    "Recent user activity",  # Name of the test to check for recent user activity
    "Freshness",  # Test category for freshness validation
    "SELECT COUNT(*) as cnt FROM silver_users.user_activity WHERE activity_timestamp >= date_sub(current_timestamp(), 30)",  # SQL query to count user activities from last 30 days
    lambda df: df.first().cnt > 0,  # Pass if at least one recent user activity exists
    severity="WARNING"  # Set severity to WARNING since freshness issues may not be critical
)

# Test: Gold layer is up to date
run_test(
    "Gold layer customer LTV exists",  # Name of the test to check if gold layer customer LTV table has data
    "Freshness",  # Test category for freshness validation
    "SELECT COUNT(*) as cnt FROM gold_customer_analytics.customer_ltv",  # SQL query to count rows in customer LTV table
    lambda df: df.first().cnt > 0  # Pass if customer LTV table has at least one row
)

# COMMAND ----------

# DBTITLE 1,QA Summary Report
# MAGIC %md
# MAGIC ## 📊 QA Summary Report
# MAGIC
# MAGIC Generate final report and exit code

# COMMAND ----------

# DBTITLE 1,Generate QA Report
print("\n" + "="*70)  # Print a separator line for visual clarity
print("📊 QA SUITE SUMMARY REPORT")  # Print the QA suite summary report title
print("="*70 + "\n")  # Print another separator line

# Convert results to DataFrame for analysis
qa_df = spark.createDataFrame(qa_results)  # Create a Spark DataFrame from the list of QA test results

# Summary statistics
total_tests = len(qa_results)  # Count the total number of tests executed
passed = sum(1 for r in qa_results if r["status"] == "PASSED")  # Count the number of tests that passed
failed = sum(1 for r in qa_results if r["status"] == "FAILED")  # Count the number of tests that failed
errors = sum(1 for r in qa_results if r["status"] == "ERROR")  # Count the number of tests that encountered errors
error_severity = sum(1 for r in qa_results if r["status"] in ["FAILED", "ERROR"] and r["severity"] == "ERROR")  # Count critical failures (failed/error with severity ERROR)
warnings = sum(1 for r in qa_results if r["status"] in ["FAILED", "ERROR"] and r["severity"] == "WARNING")  # Count warnings (failed/error with severity WARNING)

print(f"Total Tests: {total_tests}")  # Print the total number of tests
print(f"✅ Passed: {passed}")  # Print the number of passed tests
print(f"❌ Failed: {failed}")  # Print the number of failed tests
print(f"⚠️  Errors: {errors}")  # Print the number of errors
print(f"🚨 Critical Failures: {error_severity}")  # Print the number of critical failures
print(f"⚠️  Warnings: {warnings}")  # Print the number of warnings
print(f"\nSuccess Rate: {(passed/total_tests)*100:.1f}%\n")  # Print the success rate as a percentage

# Group by category
print("\n📋 Results by Category:")  # Print section header for results by category
print("-" * 70)  # Print a separator line
category_summary = qa_df.groupBy("category", "status").count().orderBy("category", "status")  # Group test results by category and status, then count and order them
display(category_summary)  # Display the grouped summary in a rich format

# Show failed tests
failed_tests = [r for r in qa_results if r["status"] in ["FAILED", "ERROR"] and r["severity"] == "ERROR"]  # Get list of critical failed/error tests
if failed_tests:  # If there are any critical failures
    print("\n🚨 CRITICAL FAILURES:")  # Print section header for critical failures
    print("-" * 70)  # Print a separator line
    for test in failed_tests:  # Iterate through each critical failure
        print(f"  ❌ {test['category']} | {test['test_name']}")  # Print the category and name of the failed test
        if 'error' in test:  # If there is an error message
            print(f"     Error: {test['error']}")  # Print the error message

# Show warnings
warning_tests = [r for r in qa_results if r["status"] in ["FAILED", "ERROR"] and r["severity"] == "WARNING"]  # Get list of warning tests
if warning_tests:  # If there are any warnings
    print("\n⚠️  WARNINGS:")  # Print section header for warnings
    print("-" * 70)  # Print a separator line
    for test in warning_tests:  # Iterate through each warning
        print(f"  ⚠️  {test['category']} | {test['test_name']}")  # Print the category and name of the warning test

# Save results to table for tracking
qa_df.write.mode("append").saveAsTable("gold_customer_analytics.qa_test_results")  # Save the QA test results DataFrame to a table for historical tracking

# Determine exit code
exit_code = 0 if error_severity == 0 else 1  # Set exit code to 0 if no critical failures, else 1

print("\n" + "="*70)  # Print a separator line
if exit_code == 0:  # If all critical tests passed
    print("✅ QA SUITE PASSED - All critical tests passed")  # Print success message
else:  # If there are critical failures
    print(f"❌ QA SUITE FAILED - {error_severity} critical test(s) failed")  # Print failure message
print("="*70)  # Print a separator line

# Store exit code for job orchestration
dbutils.notebook.exit(json.dumps({  # Exit the notebook and return summary info as JSON for orchestration
    "exit_code": exit_code,  # Include the exit code
    "total_tests": total_tests,  # Include total tests
    "passed": passed,  # Include passed tests
    "failed": failed,  # Include failed tests
    "critical_failures": error_severity,  # Include critical failures
    "warnings": warnings  # Include warnings
}))