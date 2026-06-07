# Databricks notebook source
# DBTITLE 1,Pipeline Overview
# MAGIC %md
# MAGIC # 🛠️ E-Commerce Medallion Pipeline
# MAGIC
# MAGIC ## Lakeflow Spark Declarative Pipeline Architecture
# MAGIC
# MAGIC This pipeline automates the end-to-end data flow:
# MAGIC
# MAGIC **Bronze Layer** → Streaming ingestion with Auto Loader  
# MAGIC **Silver Layer** → Data quality with expectations  
# MAGIC **Gold Layer** → Analytics aggregations  
# MAGIC
# MAGIC ## Key Features
# MAGIC * ⚡ Streaming/Incremental processing
# MAGIC * 🛡️ Data quality expectations
# MAGIC * 🔄 Automatic triggers on new data
# MAGIC * 📊 CDC support for updates/deletes
# MAGIC * 📦 Optimized with Delta Lake
# MAGIC
# MAGIC ---

# COMMAND ----------

# DBTITLE 1,Pipeline Configuration
import dlt  # Import Lakeflow Declarative Pipelines API for pipeline definitions
from pyspark.sql.functions import *  # Import all Spark SQL functions for data transformations
from pyspark.sql.types import *  # Import all Spark SQL data types for schema definitions

# Pipeline will be configured to read from source landing zones
# For this example, we'll show the pattern for incremental ingestion

# Source paths (in production, these would be S3/ADLS/GCS paths)
BRONZE_SOURCE_PATH = "/tmp/ecommerce_landing/"  # Path to raw data files for Bronze layer ingestion
CHECKPOINT_PATH = "/tmp/ecommerce_checkpoints/"  # Path to store streaming checkpoints for state management

print("✅ Pipeline configuration loaded")  # Confirm that pipeline configuration variables are set

# COMMAND ----------

# DBTITLE 1,Bronze Layer - Streaming Ingestion
# MAGIC %md
# MAGIC ## 🥉 Bronze Layer - Raw Data Ingestion
# MAGIC
# MAGIC Streaming tables with Auto Loader for incremental processing

# COMMAND ----------

# DBTITLE 1,Bronze - Users Streaming Table
@dlt.table(  # Define a streaming table in Lakeflow Declarative Pipelines
    name="bronze_users_stream",  # Set the table name for catalog registration
    comment="Streaming ingestion of raw user data with Auto Loader",  # Add a description for metadata
    table_properties={
        "quality": "bronze",  # Mark table quality as bronze (raw data)
        "pipelines.autoOptimize.zOrderCols": "user_id"  # Optimize table storage by z-ordering on user_id
    }
)
def bronze_users_stream():  # Function to return the streaming DataFrame
    """Incrementally ingest user data using Auto Loader pattern"""  # Docstring describing the function purpose
    return (
        spark.readStream  # Start a streaming read for incremental ingestion
            .format("cloudFiles")  # Use Auto Loader for efficient file discovery
            .option("cloudFiles.format", "json")  # Specify input file format (e.g., JSON)
            .option("cloudFiles.schemaLocation", f"{CHECKPOINT_PATH}/users_schema")  # Store schema for evolving data
            .option("cloudFiles.inferColumnTypes", "true")  # Automatically infer column types from data
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")  # Allow schema evolution by adding new columns
            .load(f"{BRONZE_SOURCE_PATH}/users/")  # Load files from the raw user data landing zone
            .select(  # Select and transform relevant columns for downstream processing
                col("user_id").cast("long"),  # Cast user_id to long for consistency
                col("email"),  # Select email column as-is
                col("first_name"),  # Select first_name column as-is
                col("last_name"),  # Select last_name column as-is
                col("created_at"),  # Select created_at column as-is
                col("status"),  # Select status column as-is
                col("country"),  # Select country column as-is
                current_timestamp().alias("_ingestion_timestamp"),  # Add ingestion timestamp for audit
                input_file_name().alias("_source_file")  # Track source file for lineage
            )
    )

# COMMAND ----------

# DBTITLE 1,Bronze - Orders Streaming Table
@dlt.table(  # Define a streaming table in Lakeflow Declarative Pipelines
    name="bronze_orders_stream",  # Set the table name for catalog registration
    comment="Streaming ingestion of raw order data",  # Add a description for metadata
    table_properties={
        "quality": "bronze",  # Mark table quality as bronze (raw data)
        "pipelines.autoOptimize.zOrderCols": "order_id"  # Optimize table storage by z-ordering on order_id
    }
)
def bronze_orders_stream():  # Function to return the streaming DataFrame
    """Incrementally ingest order data"""  # Docstring describing the function purpose
    return (
        spark.readStream  # Start a streaming read for incremental ingestion
            .format("cloudFiles")  # Use Auto Loader for efficient file discovery
            .option("cloudFiles.format", "json")  # Specify input file format (JSON)
            .option("cloudFiles.schemaLocation", f"{CHECKPOINT_PATH}/orders_schema")  # Store schema for evolving data
            .option("cloudFiles.inferColumnTypes", "true")  # Automatically infer column types from data
            .load(f"{BRONZE_SOURCE_PATH}/orders/")  # Load files from the raw order data landing zone
            .select(  # Select and transform relevant columns for downstream processing
                col("order_id").cast("long"),  # Cast order_id to long for consistency
                col("user_id").cast("long"),  # Cast user_id to long for consistency
                col("order_date"),  # Select order_date column as-is
                col("order_status"),  # Select order_status column as-is
                col("total_amount").cast("double"),  # Cast total_amount to double for numeric operations
                col("currency"),  # Select currency column as-is
                current_timestamp().alias("_ingestion_timestamp"),  # Add ingestion timestamp for audit
                input_file_name().alias("_source_file")  # Track source file for lineage
            )
    )

# COMMAND ----------

# DBTITLE 1,Bronze - Products Streaming Table
@dlt.table(  # Define a streaming table in Lakeflow Declarative Pipelines
    name="bronze_products_stream",  # Set the table name for catalog registration
    comment="Streaming ingestion of raw product data",  # Add a description for metadata
    table_properties={
        "quality": "bronze",  # Mark table quality as bronze (raw data)
        "pipelines.autoOptimize.zOrderCols": "product_id"  # Optimize table storage by z-ordering on product_id
    }
)
def bronze_products_stream():  # Function to return the streaming DataFrame
    """Incrementally ingest product data"""  # Docstring describing the function purpose
    return (
        spark.readStream  # Start a streaming read for incremental ingestion
            .format("cloudFiles")  # Use Auto Loader for efficient file discovery
            .option("cloudFiles.format", "json")  # Specify input file format (JSON)
            .option("cloudFiles.schemaLocation", f"{CHECKPOINT_PATH}/products_schema")  # Store schema for evolving data
            .option("cloudFiles.inferColumnTypes", "true")  # Automatically infer column types from data
            .load(f"{BRONZE_SOURCE_PATH}/products/")  # Load files from the raw product data landing zone
            .select(  # Select and transform relevant columns for downstream processing
                col("product_id").cast("long"),  # Cast product_id to long for consistency
                col("product_name"),  # Select product_name column as-is
                col("description"),  # Select description column as-is
                col("price").cast("double"),  # Cast price to double for numeric operations
                col("category"),  # Select category column as-is
                col("is_active").cast("boolean"),  # Cast is_active to boolean for consistency
                current_timestamp().alias("_ingestion_timestamp"),  # Add ingestion timestamp for audit
                input_file_name().alias("_source_file")  # Track source file for lineage
            )
    )

# COMMAND ----------

# DBTITLE 1,Silver Layer - Data Quality
# MAGIC %md
# MAGIC ## 🥈 Silver Layer - Cleaned Data with Expectations
# MAGIC
# MAGIC Materialized views with data quality rules

# COMMAND ----------

# DBTITLE 1,Silver - Users with Quality Checks
@dlt.table(  # Define a materialized view for cleaned user data
    name="silver_users_clean",  # Set the table name for catalog registration
    comment="Cleaned user data with quality expectations",  # Add a description for metadata
    table_properties={
        "quality": "silver",  # Mark table quality as silver (cleaned data)
        "pipelines.autoOptimize.zOrderCols": "user_id"  # Optimize table storage by z-ordering on user_id
    }
)
@dlt.expect_or_drop("valid_user_id", "user_id IS NOT NULL")  # Drop records where user_id is missing
@dlt.expect_or_drop("valid_email", "email IS NOT NULL AND email RLIKE '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$'")  # Drop records with invalid or missing email
@dlt.expect("has_name", "first_name IS NOT NULL")  # Warn if first_name is missing, but keep the record
def silver_users_clean():
    """Clean and standardize user data with quality checks"""  # Docstring describing the function purpose
    return (
        dlt.read_stream("bronze_users_stream")  # Read streaming data from the bronze layer
            .withColumn("email", coalesce(col("email"), lit("unknown@email.com")))  # Replace missing email with default value
            .withColumn("last_name", coalesce(col("last_name"), lit("Unknown")))  # Replace missing last_name with 'Unknown'
            .withColumn("created_date", to_date(col("created_at")))  # Convert created_at to date type for consistency
            .withColumn("status", lower(col("status")))  # Standardize status to lowercase
            .withColumn("country_code", upper(col("country")))  # Standardize country to uppercase for analytics
            .select(
                "user_id", "email", "first_name", "last_name",  # Select user identity and contact fields
                "created_date", "status", "country_code",  # Select standardized fields for downstream use
                "_ingestion_timestamp"  # Include ingestion timestamp for audit and lineage
            )
    )

# COMMAND ----------

# DBTITLE 1,Silver - Orders with Quality Checks
@dlt.table(  # Define a materialized view for cleaned order data
    name="silver_orders_clean",  # Set the table name for catalog registration
    comment="Cleaned order data with quality expectations",  # Add a description for metadata
    table_properties={
        "quality": "silver",  # Mark table quality as silver (cleaned data)
        "pipelines.autoOptimize.zOrderCols": "order_id,user_id"  # Optimize table storage by z-ordering on order_id and user_id
    }
)
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")  # Drop records where order_id is missing
@dlt.expect_or_drop("valid_amount", "total_amount IS NOT NULL AND total_amount >= 0")  # Drop records with missing or negative total_amount
@dlt.expect_or_fail("valid_currency", "currency IN ('USD', 'EUR', 'GBP', 'CAD', 'AUD', 'JPY')")  # Fail pipeline if currency is not one of the allowed values
@dlt.expect("recent_order", "order_date >= date_sub(current_date(), 365)")  # Warn if order is older than 1 year, but keep the record
def silver_orders_clean():
    """Clean and standardize order data"""  # Docstring describing the function purpose
    return (
        dlt.read_stream("bronze_orders_stream")  # Read streaming data from the bronze layer
            .withColumn("order_timestamp", to_timestamp(col("order_date")))  # Convert order_date to timestamp for consistency
            .withColumn("order_status", lower(col("order_status")))  # Standardize order_status to lowercase
            .withColumn("currency", upper(col("currency")))  # Standardize currency to uppercase
            .withColumn("total_amount", coalesce(col("total_amount"), lit(0.0)))  # Replace missing total_amount with 0.0
            .select(
                "order_id", "user_id", "order_timestamp",  # Select order identity and timestamp fields
                "order_status", "total_amount", "currency",  # Select standardized fields for downstream use
                "_ingestion_timestamp"  # Include ingestion timestamp for audit and lineage
            )
    )

# COMMAND ----------

# DBTITLE 1,Silver - Products with Quality Checks
@dlt.table(  # Define a materialized view for cleaned product data
    name="silver_products_clean",  # Set the table name for catalog registration
    comment="Cleaned product data with quality expectations",  # Add a description for metadata
    table_properties={
        "quality": "silver",  # Mark table quality as silver (cleaned data)
        "pipelines.autoOptimize.zOrderCols": "product_id"  # Optimize table storage by z-ordering on product_id
    }
)
@dlt.expect_or_drop("valid_product_id", "product_id IS NOT NULL")  # Drop records where product_id is missing
@dlt.expect_or_drop("valid_price", "price IS NOT NULL AND price >= 0")  # Drop records with missing or negative price
@dlt.expect("has_name", "product_name IS NOT NULL")  # Warn if product_name is missing, but keep the record
def silver_products_clean():  # Function to return the cleaned DataFrame
    """Clean and standardize product data"""  # Docstring describing the function purpose
    return (
        dlt.read_stream("bronze_products_stream")  # Read streaming data from the bronze layer
            .withColumn("description", coalesce(col("description"), lit("No description available")))  # Replace missing description with default text
            .withColumn("price", coalesce(col("price"), lit(0.0)))  # Replace missing price with 0.0
            .withColumn("category", initcap(col("category")))  # Standardize category to title case
            .withColumn("is_active", coalesce(col("is_active"), lit(True)))  # Replace missing is_active with True
            .select(  # Select relevant columns for downstream processing
                "product_id", "product_name", "description",
                "price", "category", "is_active",
                "_ingestion_timestamp"
            )
    )

# COMMAND ----------

# DBTITLE 1,Gold Layer - Analytics
# MAGIC %md
# MAGIC ## 🥇 Gold Layer - Analytics Ready
# MAGIC
# MAGIC Pre-computed aggregations optimized for dashboards

# COMMAND ----------

# DBTITLE 1,Gold - Customer Lifetime Value
@dlt.table(  # Define a gold analytics table in Lakeflow Declarative Pipelines
    name="gold_customer_ltv",  # Set the table name for catalog registration
    comment="Customer lifetime value analytics",  # Add a description for metadata
    table_properties={
        "quality": "gold",  # Mark table quality as gold (analytics-ready)
        "pipelines.autoOptimize.zOrderCols": "user_id"  # Optimize table storage by z-ordering on user_id
    }
)
def gold_customer_ltv():  # Function to return the analytics DataFrame
    """Calculate customer lifetime value metrics"""  # Docstring describing the function purpose
    users = dlt.read("silver_users_clean")  # Read cleaned user data from the silver layer
    orders = dlt.read("silver_orders_clean")  # Read cleaned order data from the silver layer
    
    return (
        users.alias("u")  # Alias users DataFrame as 'u' for join and column reference
            .join(  # Join users and orders to associate each user with their orders
                orders.alias("o"),  # Alias orders DataFrame as 'o'
                col("u.user_id") == col("o.user_id"),  # Join condition: user_id matches in both tables
                "left"  # Use left join to include all users, even those with no orders
            )
            .groupBy(  # Group by user to aggregate order metrics per customer
                col("u.user_id"),  # Group by user_id for unique customer metrics
                concat(col("u.first_name"), lit(" "), col("u.last_name")).alias("customer_name"),  # Create customer_name by combining first and last name
                col("u.country_code")  # Group by country_code for regional analytics
            )
            .agg(  # Aggregate metrics for each customer
                countDistinct("o.order_id").alias("total_orders"),  # Count unique orders per customer
                sum("o.total_amount").alias("lifetime_value"),  # Sum total_amount for lifetime value
                avg("o.total_amount").alias("avg_order_value"),  # Calculate average order value
                min("o.order_timestamp").alias("first_order_date"),  # Find first order date for tenure calculation
                max("o.order_timestamp").alias("last_order_date")  # Find last order date for tenure calculation
            )
            .withColumn(  # Add a column for customer tenure in days
                "customer_tenure_days",
                datediff(col("last_order_date"), col("first_order_date"))  # Calculate difference between first and last order date
            )
    )

# COMMAND ----------

# DBTITLE 1,Gold - Daily Sales Analytics
@dlt.table(  # Define a gold analytics table in Lakeflow Declarative Pipelines
    name="gold_daily_sales",  # Set the table name for catalog registration
    comment="Daily sales metrics and trends",  # Add a description for metadata
    table_properties={
        "quality": "gold",  # Mark table quality as gold (analytics-ready)
        "pipelines.autoOptimize.zOrderCols": "order_date"  # Optimize table storage by z-ordering on order_date
    }
)
def gold_daily_sales():  # Function to return the analytics DataFrame
    """Calculate daily sales aggregations"""  # Docstring describing the function purpose
    orders = dlt.read("silver_orders_clean")  # Read cleaned order data from the silver layer
    
    return (
        orders
            .withColumn("order_date", to_date("order_timestamp"))  # Convert order_timestamp to date for daily grouping
            .groupBy("order_date")  # Group records by order_date to aggregate daily metrics
            .agg(
                count("order_id").alias("order_count"),  # Count total orders for each day
                sum("total_amount").alias("total_revenue"),  # Sum total_amount for daily revenue
                avg("total_amount").alias("avg_order_value"),  # Calculate average order value per day
                countDistinct("user_id").alias("unique_customers")  # Count unique customers per day
            )
            .orderBy(desc("order_date"))  # Order results by date in descending order for reporting
    )

# COMMAND ----------

# DBTITLE 1,Gold - Product Performance
@dlt.table(  # Define a gold analytics table in Lakeflow Declarative Pipelines
    name="gold_product_performance",  # Set the table name for catalog registration
    comment="Product sales performance analytics",  # Add a description for metadata
    table_properties={  # Set table properties for optimization and quality
        "quality": "gold",  # Mark table quality as gold (analytics-ready)
        "pipelines.autoOptimize.zOrderCols": "product_id"  # Optimize table storage by z-ordering on product_id
    }
)
def gold_product_performance():  # Function to return the analytics DataFrame
    """Calculate product performance metrics"""  # Docstring describing the function purpose
    products = dlt.read("silver_products_clean")  # Read cleaned product data from the silver layer
    
    # For this example, showing the pattern  # Note: In production, you'd join with order_items for sales metrics
    # In production, you'd join with order_items  # Reminder for future enhancement
    return (
        products  # Start with the products DataFrame
            .select(  # Select relevant columns for product analytics
                "product_id",  # Product identifier
                "product_name",  # Name of the product
                "category",  # Product category
                "price",  # Product price
                "is_active"  # Product active status
            )
            .withColumn("last_updated", current_timestamp())  # Add a column for the current timestamp to track when metrics were updated
    )

# COMMAND ----------

# DBTITLE 1,Pipeline Notes
# MAGIC %md
# MAGIC ## 📝 Implementation Notes
# MAGIC
# MAGIC ### For Production Deployment
# MAGIC
# MAGIC 1. **Update source paths** to point to your actual data landing zones (S3, ADLS, GCS)
# MAGIC 2. **Configure pipeline settings:**
# MAGIC    * Target catalog and schemas
# MAGIC    * Cluster configuration
# MAGIC    * Continuous vs. Triggered mode
# MAGIC    * Notification settings
# MAGIC
# MAGIC 3. **Add remaining tables** following the same patterns
# MAGIC
# MAGIC 4. **Configure CDC** if you need to handle updates/deletes:
# MAGIC    ```python
# MAGIC    @dlt.table
# MAGIC    def silver_table_cdc():
# MAGIC        return (
# MAGIC            dlt.read_stream("bronze_table")
# MAGIC                .withColumn("_change_type", col("operation"))  # INSERT, UPDATE, DELETE
# MAGIC        )
# MAGIC    ```
# MAGIC
# MAGIC 5. **Set up monitoring** with event logs and data quality metrics
# MAGIC
# MAGIC ### Testing with Current Sample Data
# MAGIC
# MAGIC Since your current data is in static tables, you can:
# MAGIC * Export tables to cloud storage
# MAGIC * Set up the pipeline to read from there
# MAGIC * Test incremental ingestion by adding new files
# MAGIC
# MAGIC ### Triggering
# MAGIC
# MAGIC * **Continuous**: Pipeline runs constantly, processing new data immediately
# MAGIC * **Triggered**: Run on schedule or via API/Job
# MAGIC * **File Arrival**: Use Databricks File Arrival Trigger for automation