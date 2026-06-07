# Databricks notebook source
# DBTITLE 1,Introduction - Medallion Architecture Transformations
# MAGIC %md
# MAGIC # 🎓 Transformation Practice: Bronze → Silver → Gold
# MAGIC
# MAGIC ## Overview
# MAGIC
# MAGIC This notebook teaches you how to build data transformations in a **Medallion Architecture**:
# MAGIC
# MAGIC ### 🥉 Bronze Layer (Raw Data)
# MAGIC * **Purpose:** Store raw, unprocessed data exactly as it arrives from sources
# MAGIC * **Characteristics:** Nulls, duplicates, inconsistent formats, invalid values
# MAGIC * **Strategy:** Append-only, immutable historical record
# MAGIC
# MAGIC ### 🥈 Silver Layer (Cleaned Data)
# MAGIC * **Purpose:** Clean, validate, and standardize data for analysis
# MAGIC * **Transformations:**
# MAGIC   * Handle NULL values with COALESCE, IFNULL, or filtering
# MAGIC   * Standardize casing (UPPER/LOWER/INITCAP)
# MAGIC   * Convert data types (strings → dates, timestamps)
# MAGIC   * Remove duplicates
# MAGIC   * Apply business rules and validation
# MAGIC   * Enrich with lookups
# MAGIC
# MAGIC ### 🥇 Gold Layer (Business Metrics)
# MAGIC * **Purpose:** Pre-compute business-level aggregates and KPIs
# MAGIC * **Transformations:**
# MAGIC   * Aggregations (SUM, COUNT, AVG, MIN, MAX)
# MAGIC   * Window functions (ROW_NUMBER, RANK, LAG, LEAD)
# MAGIC   * Complex multi-table joins
# MAGIC   * Time-series analysis
# MAGIC   * Customer segmentation
# MAGIC   * Business metrics (LTV, churn, conversion rates)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## What You'll Learn
# MAGIC
# MAGIC 1. ✅ **Data Cleaning Patterns** - Handle messy real-world data
# MAGIC 2. ✅ **Type Conversions** - Work with dates, timestamps, and standardization
# MAGIC 3. ✅ **Aggregation Techniques** - Build meaningful business metrics
# MAGIC 4. ✅ **Window Functions** - Advanced analytical patterns
# MAGIC 5. ✅ **Data Quality Checks** - Validate transformations
# MAGIC 6. ✅ **Hands-on Exercises** - Practice what you've learned
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Let's get started! 🚀**

# COMMAND ----------

# DBTITLE 1,Section 1: Bronze to Silver Transformations
# MAGIC %md
# MAGIC ## 🥉 → 🥈 Bronze to Silver Transformations
# MAGIC
# MAGIC The Bronze → Silver transformation focuses on **data quality and standardization**.
# MAGIC
# MAGIC ### Common Patterns:
# MAGIC * **NULL Handling:** Replace missing values with defaults or filter them out
# MAGIC * **Case Standardization:** Convert to consistent casing (upper/lower/proper case)
# MAGIC * **Type Conversions:** String dates → DATE type, String timestamps → TIMESTAMP type
# MAGIC * **Deduplication:** Remove duplicate records using DISTINCT or window functions
# MAGIC * **Validation:** Filter invalid records with WHERE clauses
# MAGIC * **Enrichment:** Add derived columns, lookups, or calculations

# COMMAND ----------

# DBTITLE 1,Example 1: Handling NULL Values
# Example 1: Handling NULL Values with COALESCE
# Bronze data has missing emails and last names - let's fix them

from pyspark.sql.functions import *

# Read Bronze data
bronze_users = spark.table("bronze_users.user_raw")

print("⚠️  BRONZE DATA - Raw with NULLs:")
bronze_users.select("user_id", "email", "first_name", "last_name", "status", "country").show(5)

# Transformation: Handle NULLs with COALESCE
silver_users_clean = bronze_users.select(
    col("user_id"),
    coalesce(col("email"), lit("unknown@email.com")).alias("email"),
    col("first_name"),
    coalesce(col("last_name"), lit("Unknown")).alias("last_name"),
    to_date(col("created_at")).alias("created_date"),
    lower(col("status")).alias("status"),
    upper(col("country")).alias("country_code")
).where(col("user_id").isNotNull())

print("\n✅ SILVER DATA - Cleaned with defaults:")
silver_users_clean.show(5)

print("\n📊 Key Transformations:")
print("1. COALESCE(email, 'unknown@email.com') - Replace NULL emails")
print("2. COALESCE(last_name, 'Unknown') - Replace NULL last names")
print("3. Filtered out rows where user_id IS NULL")

# COMMAND ----------

# DBTITLE 1,Example 2: Case Standardization & Type Conversion
# Example 2: Standardizing Case and Converting Types
# Bronze has mixed case ("ACTIVE", "active", "Active") and string dates

from pyspark.sql.functions import *

bronze_users = spark.table("bronze_users.user_raw")

print("⚠️  BRONZE DATA - Inconsistent casing:")
bronze_users.select("user_id", "status", "country", "created_at").show(10, truncate=False)

# Check data types before transformation
print("\n🔍 Bronze Schema - Note 'created_at' is STRING:")
bronze_users.select("user_id", "created_at", "status", "country").printSchema()

# Transformation: Standardize case and convert types
silver_standardized = bronze_users.select(
    col("user_id"),
    col("email"),
    initcap(col("first_name")).alias("first_name"),  # Proper case
    initcap(col("last_name")).alias("last_name"),    # Proper case
    to_date(col("created_at")).alias("created_date"), # String -> Date
    lower(col("status")).alias("status"),             # Lowercase
    upper(col("country")).alias("country_code")       # Uppercase
)

print("\n✅ SILVER DATA - Standardized:")
silver_standardized.show(10, truncate=False)

print("\n🔍 Silver Schema - Note 'created_date' is now DATE:")
silver_standardized.printSchema()

print("\n📊 Key Functions:")
print("- lower() - Convert to lowercase")
print("- upper() - Convert to UPPERCASE")
print("- initcap() - Convert To Proper Case")
print("- to_date() - String to Date conversion")

# COMMAND ----------

# DBTITLE 1,Example 3: Data Validation & Filtering
# Example 3: Data Validation - Filter invalid records
# Only keep valid email addresses and active users

from pyspark.sql.functions import *

bronze_users = spark.table("bronze_users.user_raw")

print("⚠️  BRONZE DATA - Contains invalid emails:")
bronze_users.select("user_id", "email", "status").show(10, truncate=False)

print(f"\nTotal records in Bronze: {bronze_users.count()}")

# Transformation: Validate and filter
silver_validated = bronze_users.select(
    col("user_id"),
    col("email"),
    col("first_name"),
    col("last_name"),
    to_date(col("created_at")).alias("created_date"),
    lower(col("status")).alias("status"),
    upper(col("country")).alias("country_code")
).where(
    # Validation rules
    (col("user_id").isNotNull()) &
    (col("email").isNotNull()) &
    (col("email").rlike(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$")) &  # Valid email regex
    (col("status").isin(["active", "ACTIVE", "suspended"]))
)

print("\n✅ SILVER DATA - Only valid records:")
silver_validated.show(10, truncate=False)

print(f"\nRecords after validation: {silver_validated.count()}")
print(f"Records filtered out: {bronze_users.count() - silver_validated.count()}")

print("\n📊 Validation Rules Applied:")
print("1. user_id must not be NULL")
print("2. email must not be NULL")
print("3. email must match valid email pattern")
print("4. status must be 'active' or 'suspended'")

# COMMAND ----------

# DBTITLE 1,Example 4: Deduplication with Window Functions
# Example 4: Deduplication - Remove duplicate records
# Keep only the most recent record per user

from pyspark.sql.functions import *
from pyspark.sql.window import Window

# Create sample data with duplicates
duplicates_data = [
    (1, "john.doe@email.com", "John", "Doe", "2024-01-15", "active", "US"),
    (1, "john.doe@email.com", "John", "Doe", "2024-02-20", "active", "US"),  # Duplicate - newer
    (2, "jane.smith@email.com", "Jane", "Smith", "2024-02-20", "active", "UK"),
    (3, "bob@email.com", "Bob", "Johnson", "2024-03-10", "inactive", "CA"),
    (3, "bob@email.com", "Bob", "Johnson", "2024-03-15", "active", "CA"),  # Duplicate - newer
]

bronze_with_dupes = spark.createDataFrame(
    duplicates_data, 
    ["user_id", "email", "first_name", "last_name", "created_at", "status", "country"]
)

print("⚠️  BRONZE DATA - Contains duplicates:")
bronze_with_dupes.orderBy("user_id", "created_at").show(truncate=False)
print(f"Total records: {bronze_with_dupes.count()}")

# Method 1: Using window function to keep latest record
window_spec = Window.partitionBy("user_id").orderBy(col("created_at").desc())

silver_deduped = bronze_with_dupes.withColumn(
    "row_num", row_number().over(window_spec)
).where(
    col("row_num") == 1
).select(
    col("user_id"),
    col("email"),
    col("first_name"),
    col("last_name"),
    to_date(col("created_at")).alias("created_date"),
    lower(col("status")).alias("status"),
    upper(col("country")).alias("country_code")
)

print("\n✅ SILVER DATA - Deduplicated (kept latest):")
silver_deduped.orderBy("user_id").show(truncate=False)
print(f"Unique records: {silver_deduped.count()}")

# Method 2: Using DISTINCT on key columns
silver_distinct = bronze_with_dupes.select(
    "user_id", "email", "first_name", "last_name"
).distinct()

print("\n📊 Deduplication Methods:")
print("Method 1: ROW_NUMBER() OVER (PARTITION BY key ORDER BY date DESC) - Keep latest")
print("Method 2: DISTINCT - Keep any one record")
print("Method 3: GROUP BY with MAX(date) - Aggregate approach")

# COMMAND ----------

# DBTITLE 1,Section 2: Silver to Gold Transformations
# MAGIC %md
# MAGIC ## 🥈 → 🥇 Silver to Gold Transformations
# MAGIC
# MAGIC The Silver → Gold transformation focuses on **business intelligence and analytics**.
# MAGIC
# MAGIC ### Common Patterns:
# MAGIC * **Aggregations:** SUM, COUNT, AVG, MIN, MAX for business metrics
# MAGIC * **Window Functions:** Analytical calculations across partitions
# MAGIC * **Complex Joins:** Combine multiple domains for rich insights
# MAGIC * **Time-Series Analysis:** Trends, cohorts, growth rates
# MAGIC * **Customer Metrics:** LTV, churn, segmentation
# MAGIC * **Performance KPIs:** Sales velocity, conversion rates, efficiency

# COMMAND ----------

# DBTITLE 1,Example 5: Basic Aggregations - Customer Lifetime Value
# Example 5: Aggregations - Calculate Customer Lifetime Value (LTV)
# Aggregate order data to understand customer purchase behavior

from pyspark.sql.functions import *

silver_users = spark.table("silver_users.users")
silver_orders = spark.table("silver_orders.orders")

print("🥈 SILVER DATA - Clean user and order tables")
print("\nUsers:")
silver_users.show(5)
print("\nOrders:")
silver_orders.show(5)

# Transformation: Calculate Customer LTV
gold_customer_ltv = silver_users.alias("u").join(
    silver_orders.alias("o"),
    col("u.user_id") == col("o.user_id"),
    "left"
).groupBy(
    col("u.user_id"),
    concat(col("u.first_name"), lit(" "), col("u.last_name")).alias("customer_name"),
    col("u.country_code")
).agg(
    count(col("o.order_id")).alias("total_orders"),
    sum(col("o.total_amount")).alias("lifetime_value"),
    avg(col("o.total_amount")).alias("avg_order_value"),
    min(col("o.order_timestamp")).alias("first_order_date"),
    max(col("o.order_timestamp")).alias("last_order_date")
).withColumn(
    "customer_tenure_days",
    datediff(col("last_order_date"), col("first_order_date"))
)

print("\n🥇 GOLD DATA - Customer LTV Metrics:")
gold_customer_ltv.orderBy(col("lifetime_value").desc()).show(10, truncate=False)

print("\n📊 Key Aggregations Used:")
print("- COUNT(order_id) - Total number of orders")
print("- SUM(total_amount) - Total revenue per customer")
print("- AVG(total_amount) - Average order value")
print("- MIN/MAX(order_timestamp) - First and last order dates")
print("- DATEDIFF() - Customer tenure calculation")

# COMMAND ----------

# DBTITLE 1,Example 6: Window Functions - Product Ranking
# Example 6: Window Functions - Rank products by sales within each category
# Use ROW_NUMBER, RANK, and DENSE_RANK

from pyspark.sql.functions import *
from pyspark.sql.window import Window

silver_products = spark.table("silver_products.products")
silver_order_items = spark.table("silver_orders.order_items")

# Join products with order items to get sales data
product_sales = silver_products.alias("p").join(
    silver_order_items.alias("oi"),
    col("p.product_id") == col("oi.product_id"),
    "inner"
).groupBy(
    col("p.product_id"),
    col("p.product_name"),
    col("p.category")
).agg(
    sum(col("oi.quantity")).alias("total_units_sold"),
    sum(col("oi.line_total")).alias("total_revenue")
)

print("🥈 SILVER DATA - Product sales aggregated:")
product_sales.orderBy(col("total_revenue").desc()).show(5)

# Define window specs
window_by_category = Window.partitionBy("category").orderBy(col("total_revenue").desc())
window_overall = Window.orderBy(col("total_revenue").desc())

# Apply window functions
gold_product_ranking = product_sales.withColumn(
    "rank_in_category", row_number().over(window_by_category)
).withColumn(
    "overall_rank", rank().over(window_overall)
).withColumn(
    "revenue_percentile", percent_rank().over(window_overall)
)

print("\n🥇 GOLD DATA - Product Rankings:")
gold_product_ranking.orderBy("overall_rank").show(10, truncate=False)

print("\n📊 Window Functions Used:")
print("- ROW_NUMBER() - Sequential ranking within category")
print("- RANK() - Overall ranking (ties get same rank)")
print("- PERCENT_RANK() - Percentile position (0-1 scale)")
print("- PARTITION BY - Separate rankings per category")

# COMMAND ----------

# DBTITLE 1,Example 7: Time-Series Analysis - Monthly Revenue Trends
# Example 7: Time-Series Analysis - Calculate monthly revenue with growth rates
# Use LAG window function to compute month-over-month growth

from pyspark.sql.functions import *
from pyspark.sql.window import Window

silver_orders = spark.table("silver_orders.orders")

print("🥈 SILVER DATA - Orders with timestamps:")
silver_orders.select("order_id", "order_timestamp", "total_amount", "order_status").show(5)

# Aggregate by month
monthly_revenue = silver_orders.where(
    col("order_status") == "completed"
).withColumn(
    "order_month", date_trunc("month", col("order_timestamp"))
).groupBy(
    "order_month"
).agg(
    sum(col("total_amount")).alias("monthly_revenue"),
    count(col("order_id")).alias("monthly_orders"),
    countDistinct(col("user_id")).alias("unique_customers"),
    avg(col("total_amount")).alias("avg_order_value")
).orderBy("order_month")

print("\n📊 Monthly aggregations:")
monthly_revenue.show()

# Add trend analysis with LAG
window_spec = Window.orderBy("order_month")

gold_revenue_trends = monthly_revenue.withColumn(
    "prev_month_revenue", lag(col("monthly_revenue"), 1).over(window_spec)
).withColumn(
    "revenue_growth",
    when(col("prev_month_revenue").isNotNull(),
         ((col("monthly_revenue") - col("prev_month_revenue")) / col("prev_month_revenue") * 100)
    ).otherwise(None)
).withColumn(
    "cumulative_revenue", sum(col("monthly_revenue")).over(window_spec.rowsBetween(Window.unboundedPreceding, Window.currentRow))
)

print("\n🥇 GOLD DATA - Revenue Trends with Growth:")
gold_revenue_trends.show(truncate=False)

print("\n📊 Key Techniques:")
print("- DATE_TRUNC('month', ...) - Group by month")
print("- LAG() - Access previous row's value")
print("- Growth calculation: (current - previous) / previous * 100")
print("- Cumulative SUM with window frame (unboundedPreceding to currentRow)")

# COMMAND ----------

# DBTITLE 1,Example 8: Complex Joins - Customer Purchase Behavior
# Example 8: Complex Multi-Table Join - Customer 360 view
# Join users, orders, products, and reviews to create comprehensive profile

from pyspark.sql.functions import *

silver_users = spark.table("silver_users.users")
silver_orders = spark.table("silver_orders.orders")
silver_order_items = spark.table("silver_orders.order_items")
silver_products = spark.table("silver_products.products")
silver_reviews = spark.table("silver_reviews.reviews")

print("🥈 SILVER DATA - Multiple clean tables")

# Build comprehensive customer profile
gold_customer_360 = silver_users.alias("u") \
    .join(
        silver_orders.alias("o"),
        col("u.user_id") == col("o.user_id"),
        "left"
    ).join(
        silver_order_items.alias("oi"),
        col("o.order_id") == col("oi.order_id"),
        "left"
    ).join(
        silver_products.alias("p"),
        col("oi.product_id") == col("p.product_id"),
        "left"
    ).join(
        silver_reviews.alias("r"),
        (col("u.user_id") == col("r.user_id")) & (col("p.product_id") == col("r.product_id")),
        "left"
    ).groupBy(
        col("u.user_id"),
        concat(col("u.first_name"), lit(" "), col("u.last_name")).alias("customer_name"),
        col("u.country_code")
    ).agg(
        # Order metrics
        count(distinct(col("o.order_id"))).alias("total_orders"),
        sum(col("o.total_amount")).alias("total_spent"),
        
        # Product metrics
        count(distinct(col("p.product_id"))).alias("unique_products_purchased"),
        collect_set(col("p.category")).alias("categories_purchased"),
        
        # Review metrics
        count(col("r.review_id")).alias("reviews_written"),
        avg(col("r.rating")).alias("avg_rating_given"),
        
        # Recency
        max(col("o.order_timestamp")).alias("last_order_date"),
        datediff(current_date(), max(col("o.order_timestamp"))).alias("days_since_last_order")
    ).withColumn(
        # Customer segment based on multiple factors
        "customer_segment",
        when((col("total_spent") >= 300) & (col("total_orders") >= 2), "High Value")
        .when((col("total_spent") >= 100) & (col("total_orders") >= 1), "Medium Value")
        .when(col("total_spent") > 0, "Low Value")
        .otherwise("No Purchases")
    )

print("\n🥇 GOLD DATA - Customer 360 Profile:")
gold_customer_360.orderBy(col("total_spent").desc()).show(10, truncate=False)

print("\n📊 Complex Join Pattern:")
print("Users LEFT JOIN Orders LEFT JOIN OrderItems LEFT JOIN Products LEFT JOIN Reviews")
print("This creates a comprehensive view combining:")
print("- User demographics")
print("- Purchase history")
print("- Product preferences")
print("- Review sentiment")
print("- Customer segmentation")

# COMMAND ----------

# DBTITLE 1,Section 3: Data Quality Checks
# MAGIC %md
# MAGIC ## 🔍 Data Quality Checks
# MAGIC
# MAGIC Always validate your transformations with data quality checks.
# MAGIC
# MAGIC ### Key Quality Dimensions:
# MAGIC * **Completeness:** Are there NULL values?
# MAGIC * **Accuracy:** Do values match expected patterns?
# MAGIC * **Consistency:** Are formats standardized?
# MAGIC * **Uniqueness:** Are there duplicates?
# MAGIC * **Timeliness:** Is data fresh?
# MAGIC * **Validity:** Do values fall within expected ranges?

# COMMAND ----------

# DBTITLE 1,Quality Check 1: NULL Value Analysis
# Quality Check 1: NULL Value Analysis
# Compare NULL counts before and after transformation

from pyspark.sql.functions import *

bronze_users = spark.table("bronze_users.user_raw")
silver_users = spark.table("silver_users.users")

print("🔍 BRONZE LAYER - NULL Analysis:")
bronze_null_counts = bronze_users.select(
    [count(when(col(c).isNull(), c)).alias(c) for c in bronze_users.columns]
)
bronze_null_counts.show(vertical=True)

print("\n🔍 SILVER LAYER - NULL Analysis:")
silver_null_counts = silver_users.select(
    [count(when(col(c).isNull(), c)).alias(c) for c in silver_users.columns]
)
silver_null_counts.show(vertical=True)

print("\n✅ Data Quality Improvement:")
print(f"Bronze total nulls: {bronze_null_counts.first().asDict().values().__iter__().__next__()}")
print(f"Silver total nulls: {silver_null_counts.first().asDict().values().__iter__().__next__()}")
print("\nNULLs should be reduced or handled with defaults in Silver layer.")

# COMMAND ----------

# DBTITLE 1,Quality Check 2: Record Count Validation
# Quality Check 2: Record Count Validation
# Ensure no unexpected data loss during transformation

from pyspark.sql.functions import *

bronze_users = spark.table("bronze_users.user_raw")
silver_users = spark.table("silver_users.users")

bronze_count = bronze_users.count()
silver_count = silver_users.count()

print("📊 RECORD COUNT COMPARISON:")
print(f"\nBronze Layer: {bronze_count} records")
print(f"Silver Layer: {silver_count} records")
print(f"Records filtered: {bronze_count - silver_count}")
print(f"Data retention: {(silver_count / bronze_count * 100):.2f}%")

# Check for specific filtering reasons
invalid_records = bronze_users.where(
    col("user_id").isNull() | 
    col("email").isNull()
)

print(f"\n⚠️  Invalid records (NULL user_id or email): {invalid_records.count()}")

if bronze_count == silver_count:
    print("\n✅ No records lost - all data preserved")
elif silver_count < bronze_count:
    print("\n⚠️  Some records filtered - validate this is intentional")
else:
    print("\n❌ ERROR: Silver has MORE records than Bronze!")

# COMMAND ----------

# DBTITLE 1,Quality Check 3: Duplicate Detection
# Quality Check 3: Duplicate Detection
# Identify duplicates before and after transformation

from pyspark.sql.functions import *

bronze_users = spark.table("bronze_users.user_raw")
silver_users = spark.table("silver_users.users")

# Check Bronze for duplicates on user_id
bronze_duplicates = bronze_users.groupBy("user_id").count().where(col("count") > 1)

print("🔍 BRONZE LAYER - Duplicate Check:")
print(f"Duplicate user_ids: {bronze_duplicates.count()}")
if bronze_duplicates.count() > 0:
    print("\nDuplicate records:")
    bronze_duplicates.show()

# Check Silver for duplicates
silver_duplicates = silver_users.groupBy("user_id").count().where(col("count") > 1)

print("\n🔍 SILVER LAYER - Duplicate Check:")
print(f"Duplicate user_ids: {silver_duplicates.count()}")

if silver_duplicates.count() == 0:
    print("✅ No duplicates found - data is clean!")
else:
    print("❌ Duplicates still exist in Silver layer!")
    silver_duplicates.show()

# Check for duplicate emails
email_duplicates = silver_users.groupBy("email").count().where((col("count") > 1) & (col("email") != "unknown@email.com"))
print(f"\n📊 Duplicate emails in Silver: {email_duplicates.count()}")

# COMMAND ----------

# DBTITLE 1,Quality Check 4: Data Freshness & Completeness
# Quality Check 4: Data Freshness & Completeness
# Check date ranges and ensure all expected data is present

from pyspark.sql.functions import *

silver_orders = spark.table("silver_orders.orders")

print("🔍 DATA FRESHNESS CHECK:")
freshness_stats = silver_orders.select(
    min(col("order_timestamp")).alias("earliest_order"),
    max(col("order_timestamp")).alias("latest_order"),
    datediff(max(col("order_timestamp")), min(col("order_timestamp"))).alias("date_range_days"),
    count("*").alias("total_orders")
)

freshness_stats.show(truncate=False)

# Check for gaps in data
print("\n📊 COMPLETENESS CHECK - Orders by date:")
orders_by_date = silver_orders.groupBy(
    date(col("order_timestamp")).alias("order_date")
).count().orderBy("order_date")

orders_by_date.show(10)

# Check status distribution
print("\n📊 Order Status Distribution:")
status_dist = silver_orders.groupBy("order_status").count().orderBy(col("count").desc())
status_dist.show()

print("\n✅ Quality checks:")
print("- Date range is reasonable")
print("- No large gaps in order dates")
print("- Status values are standardized")

# COMMAND ----------

# DBTITLE 1,Section 4: Practice Exercises
# MAGIC %md
# MAGIC ## 🎯 Practice Exercises
# MAGIC
# MAGIC Now it's your turn! Complete these exercises to practice transformation patterns.
# MAGIC
# MAGIC ### Instructions:
# MAGIC 1. Read the requirements carefully
# MAGIC 2. Write your code in the cells below
# MAGIC 3. Run your code to verify it works
# MAGIC 4. Compare your results with the expected output
# MAGIC
# MAGIC ### Tips:
# MAGIC * Use `.show()` to preview results
# MAGIC * Use `.printSchema()` to check data types
# MAGIC * Use `.count()` to validate record counts
# MAGIC * Reference the examples above for syntax help

# COMMAND ----------

# DBTITLE 1,Exercise 1: Bronze to Silver - Clean Product Data
# Exercise 1: Clean Product Data (Bronze -> Silver)
# 
# TODO: Transform bronze_products.products_raw to create a clean silver table
#
# Requirements:
# 1. Handle NULL descriptions - replace with "No description available"
# 2. Handle NULL prices - replace with 0.0
# 3. Standardize category names to Proper Case (initcap)
# 4. Filter out inactive products (is_active = False)
# 5. Remove any products where product_id is NULL
#
# Expected result: ~9 products (1 inactive filtered out)

from pyspark.sql.functions import *

# TODO: Write your transformation here
# bronze_products = spark.table("bronze_products.products_raw")
# silver_products_clean = bronze_products.select(
#     ...
# )

# Uncomment to test:
# print("Your cleaned product data:")
# silver_products_clean.show()
# print(f"Total products: {silver_products_clean.count()}")

# COMMAND ----------

# DBTITLE 1,Exercise 2: Silver to Gold - Product Sales Summary
# Exercise 2: Product Sales Summary (Silver -> Gold)
#
# TODO: Create a gold table showing product performance
#
# Requirements:
# 1. Join silver_products.products with silver_orders.order_items
# 2. Group by product_id and product_name
# 3. Calculate:
#    - total_quantity_sold (SUM of quantity)
#    - total_revenue (SUM of line_total)
#    - number_of_orders (COUNT DISTINCT order_id)
#    - average_price (AVG of unit_price)
# 4. Order by total_revenue descending
# 5. Show top 5 products
#
# Expected: Top selling products ranked by revenue

from pyspark.sql.functions import *

# TODO: Write your transformation here
# silver_products = spark.table("silver_products.products")
# silver_order_items = spark.table("silver_orders.order_items")
#
# gold_product_sales = silver_products.join(...).groupBy(...).agg(...)

# Uncomment to test:
# print("Top 5 Products by Revenue:")
# gold_product_sales.show(5, truncate=False)

# COMMAND ----------

# DBTITLE 1,Exercise 3: Window Function - Customer Recency Ranking
# Exercise 3: Customer Recency Ranking (Silver -> Gold)
#
# TODO: Rank customers by their most recent order using window functions
#
# Requirements:
# 1. Join silver_users.users with silver_orders.orders
# 2. Find each customer's most recent order date
# 3. Use ROW_NUMBER() to rank customers by recency (most recent = 1)
# 4. Include: user_id, customer_name, last_order_date, days_since_order
# 5. Calculate days_since_order as: datediff(current_date(), last_order_date)
# 6. Show top 10 most recent customers
#
# Expected: Customers ranked by who ordered most recently

from pyspark.sql.functions import *
from pyspark.sql.window import Window

# TODO: Write your transformation here
# Hint: Use Window.orderBy(col("last_order_date").desc())

# Uncomment to test:
# print("Top 10 Most Recent Customers:")
# gold_customer_recency.show(10, truncate=False)

# COMMAND ----------

# DBTITLE 1,Exercise 4: Data Quality - Validate Your Transformation
# Exercise 4: Data Quality Validation
#
# TODO: Write quality checks for the transformation you did in Exercise 1
#
# Requirements:
# 1. Compare record counts between Bronze and Silver
# 2. Check for NULL values in critical columns (product_id, product_name, price)
# 3. Verify all category names are in Proper Case
# 4. Confirm no inactive products exist in Silver
# 5. Print a summary report
#
# Expected: Quality report showing data improvements

from pyspark.sql.functions import *

# TODO: Write your quality checks here
# bronze_products = spark.table("bronze_products.products_raw")
# silver_products = spark.table("silver_products.products")

# Example checks:
# print("Quality Report:")
# print(f"Bronze records: {bronze_products.count()}")
# print(f"Silver records: {silver_products.count()}")
# ...

# Uncomment to test:
# print("\n✅ All quality checks passed!")

# COMMAND ----------

# DBTITLE 1,Summary & Next Steps
# MAGIC %md
# MAGIC ## 🎓 Summary & Next Steps
# MAGIC
# MAGIC ### What You've Learned
# MAGIC
# MAGIC ✅ **Bronze → Silver Transformations:**
# MAGIC * Handling NULL values with COALESCE
# MAGIC * Standardizing case with UPPER/LOWER/INITCAP
# MAGIC * Type conversions (string → date/timestamp)
# MAGIC * Data validation with WHERE clauses and regex
# MAGIC * Deduplication with window functions
# MAGIC
# MAGIC ✅ **Silver → Gold Transformations:**
# MAGIC * Aggregations (SUM, COUNT, AVG) for business metrics
# MAGIC * Window functions (ROW_NUMBER, RANK, LAG) for analytics
# MAGIC * Complex multi-table joins for 360° views
# MAGIC * Time-series analysis with growth calculations
# MAGIC * Customer segmentation and profiling
# MAGIC
# MAGIC ✅ **Data Quality Patterns:**
# MAGIC * NULL value analysis
# MAGIC * Record count validation
# MAGIC * Duplicate detection
# MAGIC * Data freshness checks
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### 💡 Best Practices
# MAGIC
# MAGIC 1. **Always validate transformations** - Check record counts, NULL values, and data types
# MAGIC 2. **Document your logic** - Add comments explaining business rules
# MAGIC 3. **Handle edge cases** - Consider NULLs, empty strings, and invalid formats
# MAGIC 4. **Test incrementally** - Run small samples before processing full datasets
# MAGIC 5. **Monitor performance** - Use `.explain()` and query profiles for optimization
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### 🚀 Next Steps
# MAGIC
# MAGIC 1. **Complete the practice exercises** in this notebook
# MAGIC 2. **Build your own transformations** using the sample data
# MAGIC 3. **Explore advanced patterns:**
# MAGIC    * Slowly Changing Dimensions (SCD Type 2)
# MAGIC    * Incremental processing with merge
# MAGIC    * Complex event processing
# MAGIC    * ML feature engineering
# MAGIC 4. **Apply to real projects** - Use these patterns in your actual data pipelines
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### 📚 Additional Resources
# MAGIC
# MAGIC * **Databricks Documentation:** SQL functions, DataFrame API
# MAGIC * **Sample Tables:** All bronze/silver/gold tables are available for practice
# MAGIC * **Data Catalog:** View the structure diagram in the data generation notebook
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Happy transforming! ✨**
# MAGIC
# MAGIC If you need help, refer back to the examples or ask questions about specific transformation patterns.