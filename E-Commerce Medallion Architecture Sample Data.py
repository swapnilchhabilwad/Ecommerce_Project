# Databricks notebook source
# DBTITLE 1,Catalog Structure - Medallion Architecture Overview
# MAGIC %md
# MAGIC ## 🏗️ E-Commerce Data Catalog - Medallion Architecture Structure
# MAGIC
# MAGIC ```
# MAGIC 📊 DATABRICKS UNITY CATALOG
# MAGIC │
# MAGIC ├─── 🥉 BRONZE LAYER (Raw Data - 6 Schemas, 30 Tables)
# MAGIC │    │
# MAGIC │    ├─── 📦 bronze_users
# MAGIC │    │    ├── user_raw
# MAGIC │    │    ├── user_profiles_raw
# MAGIC │    │    ├── user_addresses_raw
# MAGIC │    │    ├── user_preferences_raw
# MAGIC │    │    └── user_activity_raw
# MAGIC │    │
# MAGIC │    ├─── 🛒 bronze_orders
# MAGIC │    │    ├── orders_raw
# MAGIC │    │    ├── order_items_raw
# MAGIC │    │    ├── order_status_raw
# MAGIC │    │    ├── order_refunds_raw
# MAGIC │    │    └── order_discounts_raw
# MAGIC │    │
# MAGIC │    ├─── 📱 bronze_products
# MAGIC │    │    ├── products_raw
# MAGIC │    │    ├── product_categories_raw
# MAGIC │    │    ├── product_inventory_raw
# MAGIC │    │    ├── product_pricing_raw
# MAGIC │    │    └── product_attributes_raw
# MAGIC │    │
# MAGIC │    ├─── 💳 bronze_payments
# MAGIC │    │    ├── payment_transactions_raw
# MAGIC │    │    ├── payment_methods_raw
# MAGIC │    │    ├── payment_gateways_raw
# MAGIC │    │    ├── payment_refunds_raw
# MAGIC │    │    └── payment_fees_raw
# MAGIC │    │
# MAGIC │    ├─── 🚚 bronze_shipments
# MAGIC │    │    ├── shipment_tracking_raw
# MAGIC │    │    ├── shipment_carriers_raw
# MAGIC │    │    ├── shipment_addresses_raw
# MAGIC │    │    ├── shipment_events_raw
# MAGIC │    │    └── shipment_costs_raw
# MAGIC │    │
# MAGIC │    └─── ⭐ bronze_reviews
# MAGIC │         ├── reviews_raw
# MAGIC │         ├── review_ratings_raw
# MAGIC │         ├── review_responses_raw
# MAGIC │         ├── review_votes_raw
# MAGIC │         └── review_moderation_raw
# MAGIC │
# MAGIC ├─── 🥈 SILVER LAYER (Cleaned Data - 6 Schemas, 30 Tables)
# MAGIC │    │
# MAGIC │    ├─── 📦 silver_users
# MAGIC │    │    ├── users
# MAGIC │    │    ├── user_profiles
# MAGIC │    │    ├── user_addresses
# MAGIC │    │    ├── user_preferences
# MAGIC │    │    └── user_activity
# MAGIC │    │
# MAGIC │    ├─── 🛒 silver_orders
# MAGIC │    │    ├── orders
# MAGIC │    │    ├── order_items
# MAGIC │    │    ├── order_status_history
# MAGIC │    │    ├── refunds
# MAGIC │    │    └── discounts_applied
# MAGIC │    │
# MAGIC │    ├─── 📱 silver_products
# MAGIC │    │    ├── products
# MAGIC │    │    ├── product_categories
# MAGIC │    │    ├── product_inventory
# MAGIC │    │    ├── product_pricing_history
# MAGIC │    │    └── product_attributes
# MAGIC │    │
# MAGIC │    ├─── 💳 silver_payments
# MAGIC │    │    ├── payment_transactions
# MAGIC │    │    ├── payment_methods
# MAGIC │    │    ├── payment_gateways
# MAGIC │    │    ├── payment_refunds
# MAGIC │    │    └── payment_fees
# MAGIC │    │
# MAGIC │    ├─── 🚚 silver_shipments
# MAGIC │    │    ├── shipment_tracking
# MAGIC │    │    ├── carriers
# MAGIC │    │    ├── shipment_addresses
# MAGIC │    │    ├── shipment_events
# MAGIC │    │    └── shipment_costs
# MAGIC │    │
# MAGIC │    └─── ⭐ silver_reviews
# MAGIC │         ├── reviews
# MAGIC │         ├── ratings
# MAGIC │         ├── review_responses
# MAGIC │         ├── review_votes
# MAGIC │         └── review_status
# MAGIC │
# MAGIC └─── 🥇 GOLD LAYER (Analytics - 6 Schemas, 30 Tables)
# MAGIC      │
# MAGIC      ├─── 👥 gold_customer_analytics
# MAGIC      │    ├── customer_ltv
# MAGIC      │    ├── customer_segments
# MAGIC      │    ├── customer_cohorts
# MAGIC      │    ├── customer_churn
# MAGIC      │    └── customer_engagement
# MAGIC      │
# MAGIC      ├─── 💰 gold_sales_analytics
# MAGIC      │    ├── daily_sales
# MAGIC      │    ├── product_performance
# MAGIC      │    ├── revenue_trends
# MAGIC      │    ├── discount_effectiveness
# MAGIC      │    └── refund_analysis
# MAGIC      │
# MAGIC      ├─── 📊 gold_product_analytics
# MAGIC      │    ├── product_popularity
# MAGIC      │    ├── inventory_turnover
# MAGIC      │    ├── pricing_optimization
# MAGIC      │    ├── category_performance
# MAGIC      │    └── product_recommendations
# MAGIC      │
# MAGIC      ├─── 💵 gold_payment_analytics
# MAGIC      │    ├── payment_success_rates
# MAGIC      │    ├── gateway_performance
# MAGIC      │    ├── payment_method_distribution
# MAGIC      │    ├── fraud_detection
# MAGIC      │    └── payment_trends
# MAGIC      │
# MAGIC      ├─── 📦 gold_logistics_analytics
# MAGIC      │    ├── delivery_performance
# MAGIC      │    ├── carrier_efficiency
# MAGIC      │    ├── shipping_cost_analysis
# MAGIC      │    ├── delivery_time_analysis
# MAGIC      │    └── shipment_volume_trends
# MAGIC      │
# MAGIC      └─── 💬 gold_feedback_analytics
# MAGIC           ├── review_sentiment
# MAGIC           ├── rating_distribution
# MAGIC           ├── product_feedback_summary
# MAGIC           ├── review_trends
# MAGIC           └── customer_satisfaction
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### 📈 Data Flow Architecture
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────────────────────────────────────────────────────┐
# MAGIC │  🥉 BRONZE LAYER                                                │
# MAGIC │  • Raw ingested data from source systems                        │
# MAGIC │  • Contains quality issues (nulls, duplicates, inconsistencies) │
# MAGIC │  • Append-only, immutable historical record                     │
# MAGIC │  • 30 tables across 6 domains                                   │
# MAGIC └──────────────────┬──────────────────────────────────────────────┘
# MAGIC                    │
# MAGIC                    │ ETL Transformations:
# MAGIC                    │ • Data cleaning
# MAGIC                    │ • Standardization
# MAGIC                    │ • Type conversions
# MAGIC                    │ • Deduplication
# MAGIC                    │ • Validation
# MAGIC                    ▼
# MAGIC ┌─────────────────────────────────────────────────────────────────┐
# MAGIC │  🥈 SILVER LAYER                                                │
# MAGIC │  • Cleaned, validated, and enriched data                        │
# MAGIC │  • Business rules applied                                        │
# MAGIC │  • Conformed dimensions                                          │
# MAGIC │  • Ready for analysis and reporting                              │
# MAGIC │  • 30 tables across 6 domains                                   │
# MAGIC └──────────────────┬──────────────────────────────────────────────┘
# MAGIC                    │
# MAGIC                    │ Aggregation & Analytics:
# MAGIC                    │ • Business metrics
# MAGIC                    │ • KPIs and dashboards
# MAGIC                    │ • Machine learning features
# MAGIC                    │ • Cross-domain joins
# MAGIC                    │ • Time-series analysis
# MAGIC                    ▼
# MAGIC ┌─────────────────────────────────────────────────────────────────┐
# MAGIC │  🥇 GOLD LAYER                                                  │
# MAGIC │  • Business-level aggregates                                     │
# MAGIC │  • Pre-computed analytics tables                                 │
# MAGIC │  • Optimized for consumption                                     │
# MAGIC │  • Powers dashboards, reports, ML models                         │
# MAGIC │  • 30 tables across 6 analytics domains                         │
# MAGIC └─────────────────────────────────────────────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### 🔍 Domain Summary
# MAGIC
# MAGIC | Domain | Bronze Schema | Silver Schema | Gold Schema | Purpose |
# MAGIC |--------|---------------|---------------|-------------|----------|
# MAGIC | 👥 **Users** | bronze_users | silver_users | gold_customer_analytics | Customer profiles, behavior, segmentation |
# MAGIC | 🛒 **Orders** | bronze_orders | silver_orders | gold_sales_analytics | Transaction processing, sales metrics |
# MAGIC | 📱 **Products** | bronze_products | silver_products | gold_product_analytics | Catalog management, inventory optimization |
# MAGIC | 💳 **Payments** | bronze_payments | silver_payments | gold_payment_analytics | Payment processing, fraud detection |
# MAGIC | 🚚 **Shipments** | bronze_shipments | silver_shipments | gold_logistics_analytics | Fulfillment tracking, delivery performance |
# MAGIC | ⭐ **Reviews** | bronze_reviews | silver_reviews | gold_feedback_analytics | Customer feedback, sentiment analysis |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### 📊 Statistics
# MAGIC
# MAGIC * **Total Schemas:** 18 (6 per layer)
# MAGIC * **Total Tables:** 90 (30 per layer)
# MAGIC * **Tables per Schema:** 5
# MAGIC * **Layers:** 3 (Bronze → Silver → Gold)
# MAGIC * **Data Quality Issues in Bronze:** Nulls, case inconsistencies, duplicates, invalid formats
# MAGIC * **Transformation Types:** Cleaning, standardization, enrichment, aggregation

# COMMAND ----------

# MAGIC %md
# MAGIC **Creating schemas in Bronze layers.**

# COMMAND ----------

for schema in [
    "bronze_users",
    "bronze_orders",
    "bronze_products",
    "bronze_payments",
    "bronze_shipments",
    "bronze_reviews"
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Creating schemas in silver Layer.**

# COMMAND ----------

for schema in [
    "silver_users",
    "silver_orders",
    "silver_products",
    "silver_payments",
    "silver_shipments",
    "silver_reviews"
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Creating Schemas in Gold Layer**

# COMMAND ----------

for schema in [
    "gold_customer_analytics",
    "gold_sales_analytics",
    "gold_product_analytics",
    "gold_payment_analytics",
    "gold_logistics_analytics",
    "gold_feedback_analytics"
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

# COMMAND ----------

# DBTITLE 1,Data Generation Overview
# MAGIC %md
# MAGIC ## E-Commerce Medallion Architecture - Sample Data Generation
# MAGIC
# MAGIC **Bronze Layer:** Raw data with quality issues (nulls, duplicates, inconsistent formats)
# MAGIC
# MAGIC **Silver Layer:** Cleaned and standardized data
# MAGIC
# MAGIC **Gold Layer:** Aggregated analytics-ready data
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Data Model:
# MAGIC * **Users Domain:** User accounts, profiles, addresses, preferences, activity
# MAGIC * **Orders Domain:** Orders, line items, status tracking, refunds, discounts
# MAGIC * **Products Domain:** Product catalog, categories, inventory, pricing, attributes
# MAGIC * **Payments Domain:** Transactions, payment methods, gateways, refunds, fees
# MAGIC * **Shipments Domain:** Tracking, carriers, addresses, events, costs
# MAGIC * **Reviews Domain:** Customer reviews, ratings, responses, votes, moderation

# COMMAND ----------

# DBTITLE 1,Bronze Layer - Users Domain
# Bronze Users - Raw data with quality issues
from pyspark.sql.functions import * #Imports all built-in PySpark SQL functions Used in Databricks / Spark for data transformations
from datetime import datetime, timedelta #Imports date/time utilities from Python datetime Used to get current date/time or parse dates
import random #Imports Python’s random module Used for: Generating random numbers Creating sample/test data

# bronze_users.user_raw
user_data = [
    (1, "john.doe@email.com", "John", "Doe", "2024-01-15", "active", "US"),
    (2, "jane.smith@email.com", "Jane", "Smith", "2024-02-20", "active", "UK"),
    (3, None, "Bob", "Johnson", "2024-03-10", "inactive", "CA"),  # Missing email
    (4, "alice@invalid", "Alice", None, "2024-01-25", "active", "US"),  # Invalid email, missing last name
    (5, "charlie.brown@email.com", "Charlie", "Brown", "2024-04-05", "ACTIVE", "us"),  # Inconsistent case
    (6, "dave.wilson@email.com", "Dave", "Wilson", "2024-02-14", "suspended", "AU"),
    (7, "eve.davis@email.com", "Eve", "Davis", "2024-03-22", "active", "UK"),
    (8, "frank.miller@email.com", "Frank", "Miller", "2024-01-30", "deleted", "DE"),
    (9, "grace.lee@email.com", "Grace", "Lee", "2024-04-12", "active", "JP"),
    (10, "henry.garcia@email.com", "Henry", "Garcia", "2024-02-28", "active", "MX")
]
spark.createDataFrame(user_data, ["user_id", "email", "first_name", "last_name", "created_at", "status", "country"]) \
    .write.mode("overwrite").saveAsTable("bronze_users.user_raw")

# bronze_users.user_profiles_raw
profile_data = [
    (1, 1, "1985-06-15", "Male", "555-0101", None),
    (2, 2, "1990-08-22", "Female", "555-0102", "Software Engineer"),
    (3, 3, None, "Male", "555-0103", "Teacher"),  # Missing DOB
    (4, 4, "1988-11-30", "F", None, "Designer"),  # Inconsistent gender format, missing phone
    (5, 5, "1992-03-17", "male", "555-0105", "Consultant"),  # Lowercase gender
    (6, 6, "1987-09-25", "Male", "555-0106", None),
    (7, 7, "1995-12-08", "Female", "555-0107", "Manager"),
    (8, 8, "1983-04-19", "Male", "invalid-phone", "Developer"),  # Invalid phone
    (9, 9, "1991-07-14", "Female", "555-0109", "Analyst"),
    (10, 10, "1989-01-05", "Male", "555-0110", "Sales Rep")
]
spark.createDataFrame(profile_data, ["profile_id", "user_id", "date_of_birth", "gender", "phone", "occupation"]) \
    .write.mode("overwrite").saveAsTable("bronze_users.user_profiles_raw")

# bronze_users.user_addresses_raw
address_data = [
    (1, 1, "123 Main St", "Apt 4B", "New York", "NY", "10001", "US", "home", True),
    (2, 1, "456 Work Ave", None, "New York", "NY", "10002", "US", "work", False),
    (3, 2, "789 London Rd", None, "London", None, "SW1A 1AA", "UK", "home", True),  # Missing state
    (4, 3, "321 Maple Dr", "Unit 5", "Toronto", "ON", None, "CA", "home", True),  # Missing postal code
    (5, 4, "654 Oak St", None, "Boston", "MA", "02101", "US", "HOME", True),  # Inconsistent case
    (6, 5, "987 Pine Ln", "Suite 200", "Chicago", "IL", "60601", "US", "work", False),
    (7, 6, "147 Beach Rd", None, "Sydney", "NSW", "2000", "AU", "home", True),
    (8, 7, "258 Park Ave", "Flat 3", "Manchester", None, "M1 1AA", "UK", "home", True),
    (9, 8, "369 River St", None, "Berlin", None, "10115", "DE", "home", True),
    (10, 9, "741 Hill Rd", "Room 12", "Tokyo", None, "100-0001", "JP", "home", True)
]
spark.createDataFrame(address_data, ["address_id", "user_id", "street_address", "address_line2", "city", "state", "postal_code", "country", "address_type", "is_default"]) \
    .write.mode("overwrite").saveAsTable("bronze_users.user_addresses_raw")

# bronze_users.user_preferences_raw
preferences_data = [
    (1, 1, "email", True, "2024-01-15"),
    (2, 1, "sms", False, "2024-01-15"),
    (3, 2, "email", True, "2024-02-20"),
    (4, 2, "push", True, "2024-02-20"),
    (5, 3, "email", None, "2024-03-10"),  # Missing preference value
    (6, 4, "EMAIL", True, "2024-01-25"),  # Inconsistent case
    (7, 5, "email", True, "2024-04-05"),
    (8, 6, "sms", True, "2024-02-14"),
    (9, 7, "email", True, "2024-03-22"),
    (10, 8, "email", False, "2024-01-30")
]
spark.createDataFrame(preferences_data, ["preference_id", "user_id", "channel", "enabled", "updated_at"]) \
    .write.mode("overwrite").saveAsTable("bronze_users.user_preferences_raw")

# bronze_users.user_activity_raw
activity_data = [
    (1, 1, "login", "2024-04-20 10:30:00", "web", "192.168.1.1"),
    (2, 1, "view_product", "2024-04-20 10:35:00", "web", "192.168.1.1"),
    (3, 2, "login", "2024-04-21 14:15:00", "mobile", None),  # Missing IP
    (4, 2, "add_to_cart", "2024-04-21 14:20:00", "mobile", "10.0.0.1"),
    (5, 3, "LOGIN", "2024-04-19 09:00:00", "web", "172.16.0.1"),  # Inconsistent case
    (6, 4, "search", "2024-04-22 16:45:00", "web", "192.168.2.1"),
    (7, 5, "checkout", "2024-04-20 11:30:00", "mobile", "10.0.0.2"),
    (8, 6, "login", "2024-04-23 08:00:00", "tablet", "192.168.3.1"),
    (9, 7, "view_product", "2024-04-21 15:30:00", "web", "172.16.0.2"),
    (10, 8, "logout", "2024-04-20 12:00:00", "web", "192.168.1.2")
]
spark.createDataFrame(activity_data, ["activity_id", "user_id", "activity_type", "activity_timestamp", "device_type", "ip_address"]) \
    .write.mode("overwrite").saveAsTable("bronze_users.user_activity_raw")

print("✓ Bronze Users tables created: user_raw, user_profiles_raw, user_addresses_raw, user_preferences_raw, user_activity_raw")

# COMMAND ----------

# DBTITLE 1,Bronze Layer - Orders, Products, Payments Domains
# BRONZE ORDERS DOMAIN
orders_data = [(1001, 1, "2024-04-15 10:30:00", "completed", 150.50, "USD"), (1002, 2, "2024-04-16 14:20:00", "pending", 89.99, "GBP"), (1003, 3, "2024-04-17 09:15:00", "CANCELLED", None, "CAD"), (1004, 4, "2024-04-18 16:45:00", "completed", 220.00, "usd"), (1005, 5, "2024-04-19 11:30:00", "shipped", 175.25, "USD"), (1006, 1, "2024-04-20 13:00:00", "completed", 95.00, "USD"), (1007, 6, "2024-04-21 08:45:00", "processing", 310.50, "AUD"), (1008, 7, "2024-04-22 15:30:00", "completed", 45.99, "GBP"), (1009, 8, None, "failed", 0.00, "EUR"), (1010, 9, "2024-04-23 10:00:00", "completed", 540.00, "JPY")]
spark.createDataFrame(orders_data, ["order_id", "user_id", "order_date", "order_status", "total_amount", "currency"]).write.mode("overwrite").saveAsTable("bronze_orders.orders_raw")

order_items_data = [(1, 1001, 101, 2, 25.00, 50.00), (2, 1001, 102, 1, 100.50, 100.50), (3, 1002, 103, 3, 29.99, 89.97), (4, 1003, 104, None, 50.00, None), (5, 1004, 105, 4, 55.00, 220.00), (6, 1005, 101, 1, 25.00, 25.00), (7, 1005, 106, 2, 75.00, 150.00), (8, 1006, 107, 1, 95.00, 95.00), (9, 1007, 108, 5, 62.10, 310.50), (10, 1008, 109, 1, 45.99, 45.99)]
spark.createDataFrame(order_items_data, ["item_id", "order_id", "product_id", "quantity", "unit_price", "line_total"]).write.mode("overwrite").saveAsTable("bronze_orders.order_items_raw")

status_data = [(1, 1001, "pending", "2024-04-15 10:30:00"), (2, 1001, "processing", "2024-04-15 11:00:00"), (3, 1001, "shipped", "2024-04-15 14:00:00"), (4, 1001, "completed", "2024-04-17 10:00:00"), (5, 1002, "pending", "2024-04-16 14:20:00"), (6, 1003, "pending", "2024-04-17 09:15:00"), (7, 1003, "CANCELLED", "2024-04-17 10:00:00"), (8, 1004, "pending", None), (9, 1004, "completed", "2024-04-18 18:00:00"), (10, 1005, "shipped", "2024-04-19 13:00:00")]
spark.createDataFrame(status_data, ["status_id", "order_id", "status", "status_timestamp"]).write.mode("overwrite").saveAsTable("bronze_orders.order_status_raw")

refunds_data = [(1, 1001, 50.00, "damaged_item", "2024-04-18", "approved"), (2, 1003, None, "customer_request", "2024-04-17", "approved"), (3, 1008, 45.99, "WRONG_ITEM", "2024-04-23", "pending"), (4, 1002, 89.99, "not_as_described", None, "approved"), (5, 1005, 75.00, "defective", "2024-04-21", "APPROVED")]
spark.createDataFrame(refunds_data, ["refund_id", "order_id", "refund_amount", "refund_reason", "refund_date", "refund_status"]).write.mode("overwrite").saveAsTable("bronze_orders.order_refunds_raw")

discounts_data = [(1, 1001, "SAVE10", "percentage", 10.0, 15.05), (2, 1002, "WELCOME", "fixed", 5.0, 5.00), (3, 1004, "BULK20", "percentage", 20.0, 44.00), (4, 1005, None, "percentage", 15.0, 26.29), (5, 1006, "SAVE10", "PERCENTAGE", 10.0, 9.50), (6, 1007, "FIRST", "fixed", None, 20.00), (7, 1010, "MEGA30", "percentage", 30.0, 162.00)]
spark.createDataFrame(discounts_data, ["discount_id", "order_id", "discount_code", "discount_type", "discount_value", "discount_amount"]).write.mode("overwrite").saveAsTable("bronze_orders.order_discounts_raw")

# BRONZE PRODUCTS DOMAIN
products_data = [(101, "Wireless Mouse", "Computer accessory", 25.00, "Electronics", True), (102, "Laptop Stand", "Adjustable aluminum stand", 100.50, "electronics", True), (103, "USB-C Cable", None, 29.99, "Accessories", True), (104, "Keyboard", "Mechanical keyboard", None, "Electronics", True), (105, "Monitor 27\"", "4K Ultra HD monitor", 55.00, "ELECTRONICS", True), (106, "Webcam HD", "1080p webcam", 75.00, "Electronics", True), (107, "Desk Lamp", "LED desk lamp", 95.00, "Home", True), (108, "Phone Case", "Protective case", 62.10, "Accessories", True), (109, "Headphones", "Wireless headphones", 45.99, "Electronics", False), (110, "Tablet Stand", "Foldable holder", 180.00, "accessories", True)]
spark.createDataFrame(products_data, ["product_id", "product_name", "description", "price", "category", "is_active"]).write.mode("overwrite").saveAsTable("bronze_products.products_raw")

categories_data = [(1, "Electronics", "Electronic devices", None), (2, "Accessories", "Various accessories", 1), (3, "Home", None, None), (4, "ELECTRONICS", "Duplicate", None), (5, "Office", "Office supplies", None), (6, "accessories", "More accessories", 1), (7, "Gaming", "Gaming equipment", 1), (8, "Audio", "Audio equipment", 1), (9, "Video", "Video equipment", 1), (10, "Storage", "Storage devices", 1)]
spark.createDataFrame(categories_data, ["category_id", "category_name", "category_description", "parent_category_id"]).write.mode("overwrite").saveAsTable("bronze_products.product_categories_raw")

inventory_data = [(1, 101, 150, "warehouse_a", "2024-04-20"), (2, 102, 75, "WAREHOUSE_A", "2024-04-20"), (3, 103, None, "warehouse_b", "2024-04-20"), (4, 104, 200, "warehouse_a", None), (5, 105, 50, "warehouse_b", "2024-04-20"), (6, 106, 120, "warehouse_a", "2024-04-20"), (7, 107, 80, "warehouse_c", "2024-04-20"), (8, 108, 300, "warehouse_a", "2024-04-20"), (9, 109, 0, "warehouse_b", "2024-04-20"), (10, 110, 95, "Warehouse_A", "2024-04-20")]
spark.createDataFrame(inventory_data, ["inventory_id", "product_id", "quantity_on_hand", "warehouse_location", "last_updated"]).write.mode("overwrite").saveAsTable("bronze_products.product_inventory_raw")

pricing_data = [(1, 101, 25.00, 20.00, "2024-01-01", "2024-12-31"), (2, 102, 100.50, None, "2024-01-01", "2024-12-31"), (3, 103, 29.99, 22.00, "2024-01-01", None), (4, 104, 50.00, 35.00, None, "2024-12-31"), (5, 105, 55.00, 40.00, "2024-01-01", "2024-12-31"), (6, 106, 75.00, 55.00, "2024-01-01", "2024-12-31"), (7, 107, 95.00, 70.00, "2024-01-01", "2024-12-31"), (8, 108, 62.10, 45.00, "2024-01-01", "2024-12-31"), (9, 109, 45.99, 30.00, "2024-02-01", "2024-12-31"), (10, 110, 180.00, 130.00, "2024-01-01", "2024-12-31")]
spark.createDataFrame(pricing_data, ["pricing_id", "product_id", "selling_price", "cost_price", "effective_from", "effective_to"]).write.mode("overwrite").saveAsTable("bronze_products.product_pricing_raw")

attributes_data = [(1, 101, "color", "Black"), (2, 101, "connectivity", "Wireless"), (3, 102, "material", "aluminum"), (4, 102, "COLOR", "Silver"), (5, 103, "length", None), (6, 104, "switch_type", "Mechanical"), (7, 105, "resolution", "4K"), (8, 106, "resolution", "1080p"), (9, 107, "light_type", "LED"), (10, 108, "material", "Silicone")]
spark.createDataFrame(attributes_data, ["attribute_id", "product_id", "attribute_name", "attribute_value"]).write.mode("overwrite").saveAsTable("bronze_products.product_attributes_raw")

# BRONZE PAYMENTS DOMAIN  
payments_data = [(1, 1001, "2024-04-15 10:35:00", 150.50, "USD", "credit_card", "completed"), (2, 1002, "2024-04-16 14:25:00", 89.99, "GBP", "paypal", "pending"), (3, 1003, "2024-04-17 09:20:00", None, "CAD", "credit_card", "failed"), (4, 1004, "2024-04-18 16:50:00", 220.00, "USD", "DEBIT_CARD", "completed"), (5, 1005, "2024-04-19 11:35:00", 175.25, "USD", "credit_card", "completed"), (6, 1006, "2024-04-20 13:05:00", 95.00, "usd", "apple_pay", "completed"), (7, 1007, "2024-04-21 08:50:00", 310.50, "AUD", "paypal", "processing"), (8, 1008, "2024-04-22 15:35:00", 45.99, "GBP", "credit_card", "completed"), (9, 1009, None, 0.00, "EUR", "credit_card", "failed"), (10, 1010, "2024-04-23 10:05:00", 540.00, "JPY", "bank_transfer", "completed")]
spark.createDataFrame(payments_data, ["payment_id", "order_id", "payment_date", "amount", "currency", "payment_method", "payment_status"]).write.mode("overwrite").saveAsTable("bronze_payments.payment_transactions_raw")

methods_data = [(1, 1, "credit_card", "Visa", "****1234", "2025-12-31", True), (2, 2, "paypal", None, "user@email.com", None, True), (3, 3, "credit_card", "mastercard", "****5678", "2024-06-30", False), (4, 4, "DEBIT_CARD", "Visa", "****9012", "2026-03-31", True), (5, 5, "credit_card", "AMEX", None, "2025-09-30", True), (6, 1, "apple_pay", None, "****1234", None, True), (7, 6, "paypal", "PayPal", "user6@email.com", None, True), (8, 7, "credit_card", "Visa", "****3456", "2025-11-30", True), (9, 8, "credit_card", "mastercard", "****7890", "2026-01-31", True), (10, 9, "bank_transfer", None, "JP1234567890", None, True)]
spark.createDataFrame(methods_data, ["method_id", "user_id", "method_type", "provider", "account_identifier", "expiry_date", "is_active"]).write.mode("overwrite").saveAsTable("bronze_payments.payment_methods_raw")

gateways_data = [(1, "Stripe", "stripe_gateway", True, 2.9, "percentage"), (2, "PayPal", "PAYPAL_GATEWAY", True, 3.5, "percentage"), (3, "Square", "square_gateway", True, 2.6, "percentage"), (4, "Authorize.net", "authnet_gateway", False, None, "percentage"), (5, "Braintree", "braintree_gateway", True, 2.9, "percentage"), (6, "Adyen", "adyen_gateway", True, 3.0, "PERCENTAGE"), (7, "Worldpay", "worldpay_gateway", True, 2.75, "percentage"), (8, "2Checkout", "2co_gateway", True, 3.5, "percentage"), (9, "Razorpay", "razorpay_gateway", True, 2.0, "percentage"), (10, "Mollie", "mollie_gateway", True, 2.8, "percentage")]
spark.createDataFrame(gateways_data, ["gateway_id", "gateway_name", "gateway_code", "is_active", "transaction_fee", "fee_type"]).write.mode("overwrite").saveAsTable("bronze_payments.payment_gateways_raw")

payment_refunds_data = [(1, 1, 50.00, "2024-04-18", "approved", 1), (2, 3, None, "2024-04-17", "approved", 1), (3, 8, 45.99, "2024-04-23", "PENDING", 1), (4, 2, 89.99, None, "approved", 2), (5, 5, 75.00, "2024-04-21", "approved", 1)]
spark.createDataFrame(payment_refunds_data, ["refund_id", "payment_id", "refund_amount", "refund_date", "refund_status", "gateway_id"]).write.mode("overwrite").saveAsTable("bronze_payments.payment_refunds_raw")

payment_fees_data = [(1, 1, 4.36, "transaction_fee", 1), (2, 2, 3.15, "transaction_fee", 2), (3, 4, 5.72, "transaction_fee", 1), (4, 5, 5.08, "TRANSACTION_FEE", 1), (5, 6, 2.47, "transaction_fee", 1), (6, 7, None, "transaction_fee", 2), (7, 8, 1.19, "transaction_fee", 1), (8, 10, 10.80, "transaction_fee", 9), (9, 1, 1.50, "currency_conversion", 1), (10, 7, 9.32, "transaction_fee", 2)]
spark.createDataFrame(payment_fees_data, ["fee_id", "payment_id", "fee_amount", "fee_type", "gateway_id"]).write.mode("overwrite").saveAsTable("bronze_payments.payment_fees_raw")

print("✓ Bronze Orders, Products, Payments tables created (15 tables)")

# COMMAND ----------

# DBTITLE 1,Bronze Layer - Shipments & Reviews Domains
# BRONZE SHIPMENTS DOMAIN
shipments_data = [(1, 1001, "TRACK001", "UPS", "2024-04-15 15:00:00", "2024-04-17 10:00:00", "delivered"), (2, 1002, "TRACK002", "fedex", "2024-04-16 16:00:00", None, "in_transit"), (3, 1004, "TRACK003", "DHL", "2024-04-18 17:00:00", "2024-04-20 14:00:00", "DELIVERED"), (4, 1005, "TRACK004", "ups", "2024-04-19 12:00:00", None, "in_transit"), (5, 1006, "TRACK005", "USPS", "2024-04-20 14:00:00", "2024-04-22 09:00:00", "delivered"), (6, 1007, "TRACK006", "FedEx", "2024-04-21 09:00:00", None, "processing"), (7, 1008, "TRACK007", "DPD", "2024-04-22 16:00:00", "2024-04-24 11:00:00", "delivered"), (8, 1010, None, "UPS", "2024-04-23 11:00:00", None, "processing"), (9, 1003, "TRACK009", "UPS", "2024-04-17 10:00:00", "2024-04-17 12:00:00", "returned"), (10, 1001, "TRACK010", "ups", "2024-04-15 15:00:00", "2024-04-17 10:00:00", "delivered")]
spark.createDataFrame(shipments_data, ["shipment_id", "order_id", "tracking_number", "carrier", "shipped_date", "delivered_date", "shipment_status"]).write.mode("overwrite").saveAsTable("bronze_shipments.shipment_tracking_raw")

carriers_data = [(1, "UPS", "ups.com", True, "Standard"), (2, "FedEx", "fedex.com", True, "Express"), (3, "DHL", "dhl.com", True, "International"), (4, "USPS", "usps.com", True, "economy"), (5, "DPD", "dpd.com", True, "Standard"), (6, "ups", "ups.com", True, "Standard"), (7, "fedex", None, True, "Express"), (8, "Amazon Logistics", "amazon.com", True, "Prime"), (9, "Canada Post", "canadapost.ca", True, "Standard"), (10, "Royal Mail", "royalmail.com", False, "Standard")]
spark.createDataFrame(carriers_data, ["carrier_id", "carrier_name", "carrier_website", "is_active", "service_level"]).write.mode("overwrite").saveAsTable("bronze_shipments.shipment_carriers_raw")

ship_addresses_data = [(1, 1, "123 Main St", "Apt 4B", "New York", "NY", "10001", "US"), (2, 2, "789 London Rd", None, "London", None, "SW1A 1AA", "UK"), (3, 4, "654 Oak St", None, "Boston", "MA", "02101", "US"), (4, 5, "987 Pine Ln", "Suite 200", "Chicago", "IL", None, "US"), (5, 1, "123 Main St", "Apt 4B", "new york", "NY", "10001", "US"), (6, 6, "147 Beach Rd", None, "Sydney", "NSW", "2000", "AU"), (7, 7, "258 Park Ave", "Flat 3", "Manchester", None, "M1 1AA", "uk"), (8, 9, "741 Hill Rd", "Room 12", "Tokyo", None, "100-0001", "JP"), (9, 3, "321 Maple Dr", "Unit 5", "Toronto", "ON", "M5V 3A8", "CA"), (10, 1, None, "Apt 4B", "New York", "NY", "10001", "US")]
spark.createDataFrame(ship_addresses_data, ["ship_address_id", "shipment_id", "street_address", "address_line2", "city", "state", "postal_code", "country"]).write.mode("overwrite").saveAsTable("bronze_shipments.shipment_addresses_raw")

ship_events_data = [(1, 1, "picked_up", "Package picked up", "2024-04-15 15:00:00", "New York, NY"), (2, 1, "in_transit", "Package in transit", "2024-04-16 08:00:00", "Philadelphia, PA"), (3, 1, "OUT_FOR_DELIVERY", "Out for delivery", "2024-04-17 09:00:00", "Boston, MA"), (4, 1, "delivered", "Package delivered", "2024-04-17 10:00:00", "Boston, MA"), (5, 2, "picked_up", "Package picked up", "2024-04-16 16:00:00", "London, UK"), (6, 2, "in_transit", None, "2024-04-17 10:00:00", "Birmingham, UK"), (7, 3, "picked_up", "Package picked up", "2024-04-18 17:00:00", "Boston, MA"), (8, 3, "delivered", "Package delivered", "2024-04-20 14:00:00", "New York, NY"), (9, 4, "PICKED_UP", "Package picked up", None, "Chicago, IL"), (10, 5, "picked_up", "Package picked up", "2024-04-20 14:00:00", "New York, NY")]
spark.createDataFrame(ship_events_data, ["event_id", "shipment_id", "event_type", "event_description", "event_timestamp", "event_location"]).write.mode("overwrite").saveAsTable("bronze_shipments.shipment_events_raw")

ship_costs_data = [(1, 1, 12.50, "USD", "standard"), (2, 2, 18.99, "GBP", "express"), (3, 3, 25.00, "USD", "STANDARD"), (4, 4, None, "USD", "standard"), (5, 5, 8.00, "usd", "economy"), (6, 6, 35.50, "AUD", "express"), (7, 7, 15.00, "GBP", "standard"), (8, 8, 45.00, "JPY", "express"), (9, 9, 12.50, "USD", "Standard"), (10, 10, 12.50, "USD", "standard")]
spark.createDataFrame(ship_costs_data, ["cost_id", "shipment_id", "shipping_cost", "currency", "shipping_method"]).write.mode("overwrite").saveAsTable("bronze_shipments.shipment_costs_raw")

# BRONZE REVIEWS DOMAIN
reviews_data = [(1, 101, 1, 5, "Great mouse!", "2024-04-20", True), (2, 102, 2, 4, "Good quality stand", "2024-04-21", True), (3, 103, 3, 3, None, "2024-04-22", True), (4, 104, 4, 5, "Best keyboard ever", "2024-04-18", True), (5, 105, 5, 2, "Monitor has dead pixels", "2024-04-23", False), (6, 106, 6, 4, "Clear video quality", "2024-04-19", True), (7, 107, 7, 5, "PERFECT LAMP", "2024-04-24", True), (8, 108, 1, 3, "Average case", None, True), (9, 109, 2, 1, "Terrible sound quality", "2024-04-22", True), (10, 110, 9, 5, "Very sturdy stand", "2024-04-25", True)]
spark.createDataFrame(reviews_data, ["review_id", "product_id", "user_id", "rating", "review_text", "review_date", "is_verified"]).write.mode("overwrite").saveAsTable("bronze_reviews.reviews_raw")

ratings_data = [(1, 1, 5, 5, 5, 5), (2, 2, 4, 4, 4, 4), (3, 3, 3, 3, None, 3), (4, 4, 5, 5, 5, 5), (5, 5, 2, 2, 1, 2), (6, 6, 4, 4, 4, 4), (7, 7, 5, 5, 5, 5), (8, 8, 3, 3, 3, None), (9, 9, 1, 1, 1, 1), (10, 10, 5, 5, 5, 5)]
spark.createDataFrame(ratings_data, ["rating_id", "review_id", "overall_rating", "quality_rating", "value_rating", "delivery_rating"]).write.mode("overwrite").saveAsTable("bronze_reviews.review_ratings_raw")

responses_data = [(1, 1, "seller", "Thank you for your review!", "2024-04-21"), (2, 4, "SELLER", "We appreciate your feedback", "2024-04-19"), (3, 5, "seller", "Sorry about the issue, please contact support", "2024-04-24"), (4, 7, "seller", "Glad you like it!", None), (5, 9, "seller", None, "2024-04-23")]
spark.createDataFrame(responses_data, ["response_id", "review_id", "responder_type", "response_text", "response_date"]).write.mode("overwrite").saveAsTable("bronze_reviews.review_responses_raw")

votes_data = [(1, 1, 2, "helpful", "2024-04-21"), (2, 1, 3, "helpful", "2024-04-22"), (3, 2, 4, "HELPFUL", "2024-04-22"), (4, 4, 5, "helpful", "2024-04-19"), (5, 5, 6, "not_helpful", "2024-04-24"), (6, 7, 7, "helpful", "2024-04-25"), (7, 9, 8, "helpful", "2024-04-23"), (8, 1, 9, "helpful", None), (9, 2, 1, "helpful", "2024-04-22"), (10, 10, 10, "helpful", "2024-04-26")]
spark.createDataFrame(votes_data, ["vote_id", "review_id", "user_id", "vote_type", "vote_date"]).write.mode("overwrite").saveAsTable("bronze_reviews.review_votes_raw")

moderation_data = [(1, 1, "approved", "clean", "2024-04-20"), (2, 2, "approved", "clean", "2024-04-21"), (3, 3, "APPROVED", "clean", "2024-04-22"), (4, 4, "approved", None, "2024-04-18"), (5, 5, "flagged", "needs_review", "2024-04-23"), (6, 6, "approved", "clean", "2024-04-19"), (7, 7, "approved", "clean", None), (8, 8, "pending", "awaiting_review", "2024-04-20"), (9, 9, "APPROVED", "clean", "2024-04-22"), (10, 10, "approved", "clean", "2024-04-25")]
spark.createDataFrame(moderation_data, ["moderation_id", "review_id", "moderation_status", "moderation_notes", "moderation_date"]).write.mode("overwrite").saveAsTable("bronze_reviews.review_moderation_raw")

print("✓ Bronze Shipments & Reviews tables created (10 tables)")

# COMMAND ----------

# DBTITLE 1,Silver Layer - Users & Orders Transformations
# SILVER USERS - Cleaned and standardized
from pyspark.sql.functions import * # Import all PySpark SQL functions for transformations

# silver_users.users - Clean and standardize user data
spark.sql("""
CREATE OR REPLACE TABLE silver_users.users AS
SELECT 
    user_id, -- Unique identifier for each user
    COALESCE(email, 'unknown@email.com') as email, -- Replace missing emails with a default value
    first_name, -- User's first name
    COALESCE(last_name, 'Unknown') as last_name, -- Replace missing last names with 'Unknown'
    to_date(created_at) as created_date, -- Convert creation date to standard date format
    lower(status) as status, -- Standardize status to lowercase
    upper(country) as country_code -- Standardize country code to uppercase
FROM bronze_users.user_raw -- Source table with raw user data
WHERE user_id IS NOT NULL -- Exclude records with missing user_id
""")

# silver_users.user_profiles - Standardize profiles
spark.sql("""
CREATE OR REPLACE TABLE silver_users.user_profiles AS
SELECT 
    profile_id, -- Unique identifier for each profile
    user_id, -- Link to user_id
    to_date(date_of_birth) as date_of_birth, -- Convert date of birth to standard date format
    CASE 
        WHEN lower(gender) IN ('male', 'm') THEN 'Male' -- Standardize gender values
        WHEN lower(gender) IN ('female', 'f') THEN 'Female'
        ELSE 'Other'
    END as gender,
    CASE 
        WHEN phone RLIKE '^[0-9]{3}-[0-9]{4}$' THEN phone -- Validate phone format, else set to NULL
        ELSE NULL 
    END as phone,
    occupation -- User's occupation
FROM bronze_users.user_profiles_raw -- Source table with raw profile data
WHERE user_id IS NOT NULL -- Exclude records with missing user_id
""")

# silver_users.user_addresses - Clean addresses
spark.sql("""
CREATE OR REPLACE TABLE silver_users.user_addresses AS
SELECT 
    address_id, -- Unique identifier for each address
    user_id, -- Link to user_id
    street_address, -- Main street address
    address_line2, -- Additional address info
    initcap(city) as city, -- Standardize city name capitalization
    upper(state) as state, -- Standardize state code to uppercase
    postal_code, -- Postal code
    upper(country) as country_code, -- Standardize country code to uppercase
    lower(address_type) as address_type, -- Standardize address type to lowercase
    is_default -- Flag for default address
FROM bronze_users.user_addresses_raw -- Source table with raw address data
WHERE user_id IS NOT NULL -- Exclude records with missing user_id
  AND street_address IS NOT NULL -- Exclude records with missing street address
""")

# silver_users.user_preferences - Standardize preferences
spark.sql("""
CREATE OR REPLACE TABLE silver_users.user_preferences AS
SELECT 
    preference_id, -- Unique identifier for each preference
    user_id, -- Link to user_id
    lower(channel) as notification_channel, -- Standardize channel to lowercase
    COALESCE(enabled, false) as is_enabled, -- Replace missing enabled values with false
    to_date(updated_at) as last_updated_date -- Convert update date to standard date format
FROM bronze_users.user_preferences_raw -- Source table with raw preferences data
WHERE user_id IS NOT NULL -- Exclude records with missing user_id
""")

# silver_users.user_activity - Clean activity data
spark.sql("""
CREATE OR REPLACE TABLE silver_users.user_activity AS
SELECT 
    activity_id, -- Unique identifier for each activity
    user_id, -- Link to user_id
    lower(activity_type) as activity_type, -- Standardize activity type to lowercase
    to_timestamp(activity_timestamp) as activity_timestamp, -- Convert activity timestamp to standard format
    lower(device_type) as device_type, -- Standardize device type to lowercase
    ip_address -- IP address of activity
FROM bronze_users.user_activity_raw -- Source table with raw activity data
WHERE user_id IS NOT NULL -- Exclude records with missing user_id
  AND activity_timestamp IS NOT NULL -- Exclude records with missing activity timestamp
""")

# SILVER ORDERS - Clean order data
spark.sql("""
CREATE OR REPLACE TABLE silver_orders.orders AS
SELECT 
    order_id, -- Unique identifier for each order
    user_id, -- Link to user_id
    to_timestamp(order_date) as order_timestamp, -- Convert order date to standard timestamp
    lower(order_status) as order_status, -- Standardize order status to lowercase
    COALESCE(total_amount, 0.0) as total_amount, -- Replace missing amounts with 0.0
    upper(currency) as currency -- Standardize currency code to uppercase
FROM bronze_orders.orders_raw -- Source table with raw order data
WHERE order_id IS NOT NULL -- Exclude records with missing order_id
  AND user_id IS NOT NULL -- Exclude records with missing user_id
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_orders.order_items AS
SELECT 
    item_id, -- Unique identifier for each order item
    order_id, -- Link to order_id
    product_id, -- Link to product_id
    COALESCE(quantity, 1) as quantity, -- Replace missing quantity with 1
    unit_price, -- Price per unit
    COALESCE(line_total, unit_price * COALESCE(quantity, 1)) as line_total -- Calculate line total if missing
FROM bronze_orders.order_items_raw -- Source table with raw order items
WHERE order_id IS NOT NULL -- Exclude records with missing order_id
  AND product_id IS NOT NULL -- Exclude records with missing product_id
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_orders.order_status_history AS
SELECT 
    status_id, -- Unique identifier for each status record
    order_id, -- Link to order_id
    lower(status) as status, -- Standardize status to lowercase
    to_timestamp(status_timestamp) as status_timestamp -- Convert status timestamp to standard format
FROM bronze_orders.order_status_raw -- Source table with raw status history
WHERE order_id IS NOT NULL -- Exclude records with missing order_id
  AND status_timestamp IS NOT NULL -- Exclude records with missing status timestamp
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_orders.refunds AS
SELECT 
    refund_id, -- Unique identifier for each refund
    order_id, -- Link to order_id
    refund_amount, -- Amount refunded
    lower(refund_reason) as refund_reason, -- Standardize refund reason to lowercase
    to_date(refund_date) as refund_date, -- Convert refund date to standard date format
    lower(refund_status) as refund_status -- Standardize refund status to lowercase
FROM bronze_orders.order_refunds_raw -- Source table with raw refund data
WHERE order_id IS NOT NULL -- Exclude records with missing order_id
  AND refund_date IS NOT NULL -- Exclude records with missing refund date
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_orders.discounts_applied AS
SELECT 
    discount_id, -- Unique identifier for each discount
    order_id, -- Link to order_id
    upper(discount_code) as discount_code, -- Standardize discount code to uppercase
    lower(discount_type) as discount_type, -- Standardize discount type to lowercase
    discount_value, -- Value of discount
    discount_amount -- Amount discounted
FROM bronze_orders.order_discounts_raw -- Source table with raw discount data
WHERE order_id IS NOT NULL -- Exclude records with missing order_id
  AND discount_amount IS NOT NULL -- Exclude records with missing discount amount
""")

print("✓ Silver Users & Orders tables created (10 tables)") # Confirmation message for table creation

# COMMAND ----------

# DBTITLE 1,Silver Layer - Products & Payments Transformations
# SILVER PRODUCTS - Clean product data
spark.sql("""
CREATE OR REPLACE TABLE silver_products.products AS -- Create/replace cleaned products table in Silver layer
SELECT 
    product_id, -- Unique product identifier
    product_name, -- Product name
    COALESCE(description, 'No description available') as description, -- Fill missing descriptions with default text
    COALESCE(price, 0.0) as price, -- Fill missing prices with 0.0
    initcap(category) as category, -- Standardize category capitalization
    is_active -- Product active status
FROM bronze_products.products_raw -- Source: raw products table in Bronze layer
WHERE product_id IS NOT NULL -- Exclude records with missing product_id
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_products.product_categories AS -- Create/replace cleaned product categories table
SELECT DISTINCT
    row_number() OVER (ORDER BY lower(category_name)) as category_id, -- Generate unique category_id using row_number
    initcap(category_name) as category_name, -- Standardize category name capitalization
    COALESCE(category_description, 'No description') as category_description, -- Fill missing descriptions
    parent_category_id -- Parent category reference
FROM bronze_products.product_categories_raw -- Source: raw product categories table
WHERE category_name IS NOT NULL -- Exclude records with missing category_name
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_products.product_inventory AS -- Create/replace cleaned product inventory table
SELECT 
    inventory_id, -- Unique inventory record identifier
    product_id, -- Product reference
    COALESCE(quantity_on_hand, 0) as quantity_on_hand, -- Fill missing inventory with 0
    lower(warehouse_location) as warehouse_location, -- Standardize warehouse location to lowercase
    to_date(last_updated) as last_updated_date -- Convert last updated to date format
FROM bronze_products.product_inventory_raw -- Source: raw inventory table
WHERE product_id IS NOT NULL -- Exclude records with missing product_id
  AND last_updated IS NOT NULL -- Exclude records with missing last_updated
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_products.product_pricing_history AS -- Create/replace cleaned pricing history table
SELECT 
    pricing_id, -- Unique pricing record identifier
    product_id, -- Product reference
    selling_price, -- Selling price
    cost_price, -- Cost price
    to_date(effective_from) as effective_from_date, -- Convert effective_from to date
    to_date(effective_to) as effective_to_date -- Convert effective_to to date
FROM bronze_products.product_pricing_raw -- Source: raw pricing table
WHERE product_id IS NOT NULL -- Exclude records with missing product_id
  AND effective_from IS NOT NULL -- Exclude records with missing effective_from
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_products.product_attributes AS -- Create/replace cleaned product attributes table
SELECT 
    attribute_id, -- Unique attribute record identifier
    product_id, -- Product reference
    lower(attribute_name) as attribute_name, -- Standardize attribute name to lowercase
    attribute_value -- Attribute value
FROM bronze_products.product_attributes_raw -- Source: raw attributes table
WHERE product_id IS NOT NULL -- Exclude records with missing product_id
  AND attribute_name IS NOT NULL -- Exclude records with missing attribute_name
  AND attribute_value IS NOT NULL -- Exclude records with missing attribute_value
""")

# SILVER PAYMENTS - Clean payment data
spark.sql("""
CREATE OR REPLACE TABLE silver_payments.payment_transactions AS -- Create/replace cleaned payment transactions table
SELECT 
    payment_id, -- Unique payment record identifier
    order_id, -- Order reference
    to_timestamp(payment_date) as payment_timestamp, -- Convert payment_date to timestamp
    COALESCE(amount, 0.0) as amount, -- Fill missing amounts with 0.0
    upper(currency) as currency, -- Standardize currency code to uppercase
    lower(payment_method) as payment_method, -- Standardize payment method to lowercase
    lower(payment_status) as payment_status -- Standardize payment status to lowercase
FROM bronze_payments.payment_transactions_raw -- Source: raw payment transactions table
WHERE order_id IS NOT NULL -- Exclude records with missing order_id
  AND payment_date IS NOT NULL -- Exclude records with missing payment_date
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_payments.payment_methods AS -- Create/replace cleaned payment methods table
SELECT 
    method_id, -- Unique payment method identifier
    user_id, -- User reference
    lower(method_type) as method_type, -- Standardize method type to lowercase
    initcap(provider) as provider, -- Standardize provider name capitalization
    account_identifier, -- Account identifier (masked or email)
    to_date(expiry_date) as expiry_date, -- Convert expiry_date to date
    is_active -- Method active status
FROM bronze_payments.payment_methods_raw -- Source: raw payment methods table
WHERE user_id IS NOT NULL -- Exclude records with missing user_id
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_payments.payment_gateways AS -- Create/replace cleaned payment gateways table
SELECT DISTINCT
    gateway_id, -- Unique gateway identifier
    gateway_name, -- Gateway name
    lower(gateway_code) as gateway_code, -- Standardize gateway code to lowercase
    is_active, -- Gateway active status
    transaction_fee, -- Transaction fee
    lower(fee_type) as fee_type -- Standardize fee type to lowercase
FROM bronze_payments.payment_gateways_raw -- Source: raw payment gateways table
WHERE gateway_name IS NOT NULL -- Exclude records with missing gateway_name
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_payments.payment_refunds AS -- Create/replace cleaned payment refunds table
SELECT 
    refund_id, -- Unique refund record identifier
    payment_id, -- Payment reference
    refund_amount, -- Refund amount
    to_date(refund_date) as refund_date, -- Convert refund_date to date
    lower(refund_status) as refund_status, -- Standardize refund status to lowercase
    gateway_id -- Gateway reference
FROM bronze_payments.payment_refunds_raw -- Source: raw payment refunds table
WHERE payment_id IS NOT NULL -- Exclude records with missing payment_id
  AND refund_date IS NOT NULL -- Exclude records with missing refund_date
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_payments.payment_fees AS -- Create/replace cleaned payment fees table
SELECT 
    fee_id, -- Unique fee record identifier
    payment_id, -- Payment reference
    COALESCE(fee_amount, 0.0) as fee_amount, -- Fill missing fee amounts with 0.0
    lower(fee_type) as fee_type, -- Standardize fee type to lowercase
    gateway_id -- Gateway reference
FROM bronze_payments.payment_fees_raw -- Source: raw payment fees table
WHERE payment_id IS NOT NULL -- Exclude records with missing payment_id
""")

print("✓ Silver Products & Payments tables created (10 tables)") # Confirmation message for table creation

# COMMAND ----------

# DBTITLE 1,Silver Layer - Shipments & Reviews Transformations
# SILVER SHIPMENTS - Clean shipment data

spark.sql("""
CREATE OR REPLACE TABLE silver_shipments.shipment_tracking AS -- Create/replace cleaned shipment tracking table
SELECT 
    shipment_id, -- Unique shipment identifier
    order_id, -- Order reference for shipment
    tracking_number, -- Shipment tracking number
    initcap(carrier) as carrier_name, -- Standardize carrier name capitalization
    to_timestamp(shipped_date) as shipped_timestamp, -- Convert shipped date to timestamp
    to_timestamp(delivered_date) as delivered_timestamp, -- Convert delivered date to timestamp
    lower(shipment_status) as shipment_status -- Standardize shipment status to lowercase
FROM bronze_shipments.shipment_tracking_raw -- Source: raw shipment tracking table
WHERE order_id IS NOT NULL -- Exclude records with missing order_id
  AND shipped_date IS NOT NULL -- Exclude records with missing shipped_date
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_shipments.carriers AS -- Create/replace cleaned carriers table
SELECT DISTINCT
    row_number() OVER (ORDER BY lower(carrier_name)) as carrier_id, -- Generate unique carrier_id using row_number
    initcap(carrier_name) as carrier_name, -- Standardize carrier name capitalization
    carrier_website, -- Carrier website URL
    is_active, -- Carrier active status
    initcap(service_level) as service_level -- Standardize service level capitalization
FROM bronze_shipments.shipment_carriers_raw -- Source: raw carrier table
WHERE carrier_name IS NOT NULL -- Exclude records with missing carrier_name
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_shipments.shipment_addresses AS -- Create/replace cleaned shipment addresses table
SELECT 
    ship_address_id, -- Unique shipment address identifier
    shipment_id, -- Shipment reference
    street_address, -- Main street address
    address_line2, -- Additional address info
    initcap(city) as city, -- Standardize city name capitalization
    upper(state) as state, -- Standardize state code to uppercase
    postal_code, -- Postal code
    upper(country) as country_code -- Standardize country code to uppercase
FROM bronze_shipments.shipment_addresses_raw -- Source: raw shipment addresses table
WHERE shipment_id IS NOT NULL -- Exclude records with missing shipment_id
  AND street_address IS NOT NULL -- Exclude records with missing street_address
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_shipments.shipment_events AS -- Create/replace cleaned shipment events table
SELECT 
    event_id, -- Unique event identifier
    shipment_id, -- Shipment reference
    lower(event_type) as event_type, -- Standardize event type to lowercase
    event_description, -- Description of event
    to_timestamp(event_timestamp) as event_timestamp, -- Convert event timestamp to standard format
    event_location -- Location of event
FROM bronze_shipments.shipment_events_raw -- Source: raw shipment events table
WHERE shipment_id IS NOT NULL -- Exclude records with missing shipment_id
  AND event_timestamp IS NOT NULL -- Exclude records with missing event_timestamp
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_shipments.shipment_costs AS -- Create/replace cleaned shipment costs table
SELECT 
    cost_id, -- Unique cost record identifier
    shipment_id, -- Shipment reference
    COALESCE(shipping_cost, 0.0) as shipping_cost, -- Fill missing shipping costs with 0.0
    upper(currency) as currency, -- Standardize currency code to uppercase
    lower(shipping_method) as shipping_method -- Standardize shipping method to lowercase
FROM bronze_shipments.shipment_costs_raw -- Source: raw shipment costs table
WHERE shipment_id IS NOT NULL -- Exclude records with missing shipment_id
""")

# SILVER REVIEWS - Clean review data

spark.sql("""
CREATE OR REPLACE TABLE silver_reviews.reviews AS -- Create/replace cleaned reviews table
SELECT 
    review_id, -- Unique review identifier
    product_id, -- Product reference
    user_id, -- User reference
    rating, -- Review rating
    review_text, -- Review text
    to_date(review_date) as review_date, -- Convert review date to standard date format
    is_verified -- Verified purchase flag
FROM bronze_reviews.reviews_raw -- Source: raw reviews table
WHERE product_id IS NOT NULL -- Exclude records with missing product_id
  AND user_id IS NOT NULL -- Exclude records with missing user_id
  AND review_date IS NOT NULL -- Exclude records with missing review_date
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_reviews.ratings AS -- Create/replace cleaned ratings table
SELECT 
    rating_id, -- Unique rating identifier
    review_id, -- Review reference
    overall_rating, -- Overall rating
    quality_rating, -- Quality rating
    value_rating, -- Value rating
    delivery_rating -- Delivery rating
FROM bronze_reviews.review_ratings_raw -- Source: raw ratings table
WHERE review_id IS NOT NULL -- Exclude records with missing review_id
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_reviews.review_responses AS -- Create/replace cleaned review responses table
SELECT 
    response_id, -- Unique response identifier
    review_id, -- Review reference
    lower(responder_type) as responder_type, -- Standardize responder type to lowercase
    response_text, -- Response text
    to_date(response_date) as response_date -- Convert response date to standard date format
FROM bronze_reviews.review_responses_raw -- Source: raw review responses table
WHERE review_id IS NOT NULL -- Exclude records with missing review_id
  AND response_text IS NOT NULL -- Exclude records with missing response_text
  AND response_date IS NOT NULL -- Exclude records with missing response_date
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_reviews.review_votes AS -- Create/replace cleaned review votes table
SELECT 
    vote_id, -- Unique vote identifier
    review_id, -- Review reference
    user_id, -- User reference
    lower(vote_type) as vote_type, -- Standardize vote type to lowercase
    to_date(vote_date) as vote_date -- Convert vote date to standard date format
FROM bronze_reviews.review_votes_raw -- Source: raw review votes table
WHERE review_id IS NOT NULL -- Exclude records with missing review_id
  AND user_id IS NOT NULL -- Exclude records with missing user_id
  AND vote_date IS NOT NULL -- Exclude records with missing vote_date
""")

spark.sql("""
CREATE OR REPLACE TABLE silver_reviews.review_status AS -- Create/replace cleaned review status table
SELECT 
    moderation_id, -- Unique moderation identifier
    review_id, -- Review reference
    lower(moderation_status) as review_status, -- Standardize moderation status to lowercase
    moderation_notes, -- Moderation notes
    to_date(moderation_date) as moderation_date -- Convert moderation date to standard date format
FROM bronze_reviews.review_moderation_raw -- Source: raw review moderation table
WHERE review_id IS NOT NULL -- Exclude records with missing review_id
  AND moderation_date IS NOT NULL -- Exclude records with missing moderation_date
""")

print("✓ Silver Shipments & Reviews tables created (10 tables)") # Confirmation message for table creation

# COMMAND ----------

# DBTITLE 1,Gold Layer - Customer & Sales Analytics
# GOLD CUSTOMER ANALYTICS

spark.sql("""
CREATE OR REPLACE TABLE gold_customer_analytics.customer_ltv AS -- Create/replace customer lifetime value analytics table
SELECT 
    u.user_id, -- Unique identifier for each user
    u.first_name || ' ' || u.last_name as customer_name, -- Concatenate first and last name for customer name
    u.country_code, -- User's country code
    COUNT(DISTINCT o.order_id) as total_orders, -- Count total unique orders for each user
    SUM(o.total_amount) as lifetime_value, -- Sum of all order amounts for lifetime value
    AVG(o.total_amount) as avg_order_value, -- Average order value for each user
    MIN(o.order_timestamp) as first_order_date, -- First order date for each user
    MAX(o.order_timestamp) as last_order_date, -- Last order date for each user
    datediff(MAX(o.order_timestamp), MIN(o.order_timestamp)) as customer_tenure_days -- Number of days between first and last order
FROM silver_users.users u -- Source: cleaned users table
LEFT JOIN silver_orders.orders o ON u.user_id = o.user_id -- Join orders to users to get order metrics
GROUP BY u.user_id, u.first_name, u.last_name, u.country_code -- Group by user to aggregate metrics
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_customer_analytics.customer_segments AS -- Create/replace customer segmentation analytics table
SELECT 
    user_id, -- Unique identifier for each user
    customer_name, -- Customer name
    CASE 
        WHEN lifetime_value >= 500 THEN 'High Value' -- Segment users by lifetime value
        WHEN lifetime_value >= 200 THEN 'Medium Value'
        WHEN lifetime_value > 0 THEN 'Low Value'
        ELSE 'No Purchases'
    END as value_segment,
    CASE 
        WHEN total_orders >= 5 THEN 'Frequent' -- Segment users by order frequency
        WHEN total_orders >= 2 THEN 'Regular'
        WHEN total_orders = 1 THEN 'One-time'
        ELSE 'No Purchases'
    END as frequency_segment,
    lifetime_value, -- Lifetime value metric
    total_orders -- Total orders metric
FROM gold_customer_analytics.customer_ltv -- Source: customer lifetime value table
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_customer_analytics.customer_cohorts AS -- Create/replace customer cohort analytics table
SELECT 
    date_trunc('month', u.created_date) as cohort_month, -- Group users by month of account creation
    COUNT(DISTINCT u.user_id) as cohort_size, -- Count users in each cohort
    COUNT(DISTINCT o.user_id) as customers_with_orders, -- Count users in cohort who placed orders
    COUNT(DISTINCT o.order_id) as total_orders, -- Count total orders in cohort
    SUM(o.total_amount) as total_revenue, -- Sum revenue for cohort
    AVG(o.total_amount) as avg_order_value -- Average order value for cohort
FROM silver_users.users u -- Source: cleaned users table
LEFT JOIN silver_orders.orders o ON u.user_id = o.user_id -- Join orders to users for cohort metrics
GROUP BY date_trunc('month', u.created_date) -- Group by cohort month
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_customer_analytics.customer_churn AS -- Create/replace customer churn analytics table
SELECT 
    u.user_id, -- Unique identifier for each user
    u.first_name || ' ' || u.last_name as customer_name, -- Customer name
    MAX(o.order_timestamp) as last_order_date, -- Most recent order date for each user
    datediff(current_date(), MAX(o.order_timestamp)) as days_since_last_order, -- Days since last order
    CASE 
        WHEN datediff(current_date(), MAX(o.order_timestamp)) > 90 THEN 'Churned' -- Churn status based on days since last order
        WHEN datediff(current_date(), MAX(o.order_timestamp)) > 30 THEN 'At Risk'
        ELSE 'Active'
    END as churn_status
FROM silver_users.users u -- Source: cleaned users table
INNER JOIN silver_orders.orders o ON u.user_id = o.user_id -- Join orders to users for churn metrics
GROUP BY u.user_id, u.first_name, u.last_name -- Group by user
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_customer_analytics.customer_engagement AS -- Create/replace customer engagement analytics table
SELECT 
    u.user_id, -- Unique identifier for each user
    u.first_name || ' ' || u.last_name as customer_name, -- Customer name
    COUNT(DISTINCT a.activity_id) as total_activities, -- Count total activities for each user
    COUNT(DISTINCT CASE WHEN a.activity_type = 'login' THEN a.activity_id END) as login_count, -- Count login activities
    COUNT(DISTINCT CASE WHEN a.activity_type = 'view_product' THEN a.activity_id END) as product_views, -- Count product view activities
    COUNT(DISTINCT CASE WHEN a.activity_type = 'add_to_cart' THEN a.activity_id END) as add_to_cart_count, -- Count add to cart activities
    MAX(a.activity_timestamp) as last_activity_date -- Most recent activity date
FROM silver_users.users u -- Source: cleaned users table
LEFT JOIN silver_users.user_activity a ON u.user_id = a.user_id -- Join user activity to users for engagement metrics
GROUP BY u.user_id, u.first_name, u.last_name -- Group by user
""")

# GOLD SALES ANALYTICS

spark.sql("""
CREATE OR REPLACE TABLE gold_sales_analytics.daily_sales AS -- Create/replace daily sales analytics table
SELECT 
    date(o.order_timestamp) as sale_date, -- Extract date from order timestamp
    COUNT(DISTINCT o.order_id) as total_orders, -- Count total orders per day
    COUNT(DISTINCT o.user_id) as unique_customers, -- Count unique customers per day
    SUM(o.total_amount) as total_revenue, -- Sum revenue per day
    AVG(o.total_amount) as avg_order_value, -- Average order value per day
    SUM(CASE WHEN o.order_status = 'completed' THEN o.total_amount ELSE 0 END) as completed_revenue -- Sum completed order revenue
FROM silver_orders.orders o -- Source: cleaned orders table
GROUP BY date(o.order_timestamp) -- Group by sale date
ORDER BY sale_date -- Order results by sale date
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_sales_analytics.product_performance AS -- Create/replace product performance analytics table
SELECT 
    p.product_id, -- Unique product identifier
    p.product_name, -- Product name
    p.category, -- Product category
    COUNT(DISTINCT oi.order_id) as times_ordered, -- Count number of orders for product
    SUM(oi.quantity) as total_quantity_sold, -- Sum total quantity sold for product
    SUM(oi.line_total) as total_revenue, -- Sum total revenue for product
    AVG(oi.unit_price) as avg_selling_price -- Average selling price for product
FROM silver_products.products p -- Source: cleaned products table
INNER JOIN silver_orders.order_items oi ON p.product_id = oi.product_id -- Join order items to products for metrics
GROUP BY p.product_id, p.product_name, p.category -- Group by product
ORDER BY total_revenue DESC -- Order by total revenue descending
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_sales_analytics.revenue_trends AS -- Create/replace monthly revenue trends analytics table
SELECT 
    date_trunc('month', o.order_timestamp) as month, -- Truncate order timestamp to month
    SUM(o.total_amount) as monthly_revenue, -- Sum revenue per month
    COUNT(DISTINCT o.order_id) as monthly_orders, -- Count orders per month
    COUNT(DISTINCT o.user_id) as monthly_customers, -- Count customers per month
    AVG(o.total_amount) as avg_order_value -- Average order value per month
FROM silver_orders.orders o -- Source: cleaned orders table
WHERE o.order_status = 'completed' -- Only include completed orders
GROUP BY date_trunc('month', o.order_timestamp) -- Group by month
ORDER BY month -- Order results by month
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_sales_analytics.discount_effectiveness AS -- Create/replace discount effectiveness analytics table
SELECT 
    d.discount_code, -- Discount code
    d.discount_type, -- Discount type
    COUNT(DISTINCT d.order_id) as times_used, -- Count times discount was used
    SUM(d.discount_amount) as total_discount_given, -- Sum total discount given
    AVG(d.discount_amount) as avg_discount_amount, -- Average discount amount
    SUM(o.total_amount) as total_revenue_with_discount -- Sum revenue for orders with discount
FROM silver_orders.discounts_applied d -- Source: applied discounts table
INNER JOIN silver_orders.orders o ON d.order_id = o.order_id -- Join orders to discounts for metrics
GROUP BY d.discount_code, d.discount_type -- Group by discount code and type
ORDER BY times_used DESC -- Order by times used descending
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_sales_analytics.refund_analysis AS -- Create/replace refund analysis analytics table
SELECT 
    r.refund_reason, -- Reason for refund
    COUNT(DISTINCT r.order_id) as refund_count, -- Count number of refunds per reason
    SUM(r.refund_amount) as total_refunded, -- Sum total refunded amount per reason
    AVG(r.refund_amount) as avg_refund_amount, -- Average refund amount per reason
    COUNT(DISTINCT o.user_id) as affected_customers -- Count unique customers affected by refunds
FROM silver_orders.refunds r -- Source: processed refunds table
INNER JOIN silver_orders.orders o ON r.order_id = o.order_id -- Join orders to refunds for metrics
GROUP BY r.refund_reason -- Group by refund reason
ORDER BY refund_count DESC -- Order by refund count descending
""")

print("✓ Gold Customer & Sales Analytics tables created (10 tables)") # Confirmation message for table creation

# COMMAND ----------

# DBTITLE 1,Gold Layer - Product, Payment & Logistics Analytics
# GOLD PRODUCT ANALYTICS

spark.sql("""
CREATE OR REPLACE TABLE gold_product_analytics.product_popularity AS -- Create/replace product popularity analytics table
SELECT 
    p.product_id, -- Unique product identifier
    p.product_name, -- Product name
    p.category, -- Product category
    SUM(oi.quantity) as total_units_sold, -- Total units sold for each product
    COUNT(DISTINCT oi.order_id) as number_of_orders, -- Number of unique orders for each product
    COUNT(DISTINCT r.review_id) as review_count, -- Number of reviews for each product
    AVG(r.rating) as avg_rating -- Average rating for each product
FROM silver_products.products p -- Source: cleaned products table
LEFT JOIN silver_orders.order_items oi ON p.product_id = oi.product_id -- Join order items to products for sales metrics
LEFT JOIN silver_reviews.reviews r ON p.product_id = r.product_id -- Join reviews to products for feedback metrics
GROUP BY p.product_id, p.product_name, p.category -- Group by product to aggregate metrics
ORDER BY total_units_sold DESC -- Order by total units sold descending
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_product_analytics.inventory_turnover AS -- Create/replace inventory turnover analytics table
SELECT 
    p.product_id, -- Unique product identifier
    p.product_name, -- Product name
    i.warehouse_location, -- Warehouse location for inventory
    i.quantity_on_hand, -- Current inventory quantity
    COALESCE(SUM(oi.quantity), 0) as units_sold, -- Total units sold for each product (fill missing with 0)
    CASE 
        WHEN i.quantity_on_hand = 0 THEN 'Out of Stock' -- Stock status based on inventory quantity
        WHEN i.quantity_on_hand < 50 THEN 'Low Stock'
        WHEN i.quantity_on_hand < 100 THEN 'Moderate Stock'
        ELSE 'High Stock'
    END as stock_status -- Categorize stock status
FROM silver_products.products p -- Source: cleaned products table
INNER JOIN silver_products.product_inventory i ON p.product_id = i.product_id -- Join inventory to products for stock metrics
LEFT JOIN silver_orders.order_items oi ON p.product_id = oi.product_id -- Join order items to products for sales metrics
GROUP BY p.product_id, p.product_name, i.warehouse_location, i.quantity_on_hand -- Group by product and warehouse
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_product_analytics.pricing_optimization AS -- Create/replace pricing optimization analytics table
SELECT 
    p.product_id, -- Unique product identifier
    p.product_name, -- Product name
    pr.selling_price, -- Current selling price
    pr.cost_price, -- Current cost price
    (pr.selling_price - pr.cost_price) as profit_margin, -- Calculate profit margin
    ((pr.selling_price - pr.cost_price) / pr.cost_price * 100) as margin_percentage, -- Calculate margin percentage
    COALESCE(SUM(oi.quantity), 0) as units_sold, -- Total units sold for each product (fill missing with 0)
    COALESCE(SUM(oi.line_total), 0) as total_revenue -- Total revenue for each product (fill missing with 0)
FROM silver_products.products p -- Source: cleaned products table
INNER JOIN silver_products.product_pricing_history pr ON p.product_id = pr.product_id -- Join pricing history to products for margin analysis
LEFT JOIN silver_orders.order_items oi ON p.product_id = oi.product_id -- Join order items to products for sales metrics
WHERE pr.effective_to_date >= current_date() -- Only include pricing records that are currently effective
GROUP BY p.product_id, p.product_name, pr.selling_price, pr.cost_price -- Group by product and pricing
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_product_analytics.category_performance AS -- Create/replace category performance analytics table
SELECT 
    p.category, -- Product category
    COUNT(DISTINCT p.product_id) as product_count, -- Number of unique products in category
    SUM(oi.quantity) as total_units_sold, -- Total units sold in category
    SUM(oi.line_total) as total_revenue, -- Total revenue in category
    AVG(oi.unit_price) as avg_price_point, -- Average price point in category
    AVG(r.rating) as avg_category_rating -- Average rating in category
FROM silver_products.products p -- Source: cleaned products table
LEFT JOIN silver_orders.order_items oi ON p.product_id = oi.product_id -- Join order items to products for sales metrics
LEFT JOIN silver_reviews.reviews r ON p.product_id = r.product_id -- Join reviews to products for feedback metrics
GROUP BY p.category -- Group by category to aggregate metrics
ORDER BY total_revenue DESC -- Order by total revenue descending
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_product_analytics.product_recommendations AS -- Create/replace product recommendations analytics table
SELECT 
    oi1.product_id as source_product_id, -- Source product identifier
    p1.product_name as source_product_name, -- Source product name
    oi2.product_id as recommended_product_id, -- Recommended product identifier
    p2.product_name as recommended_product_name, -- Recommended product name
    COUNT(DISTINCT oi1.order_id) as times_bought_together -- Number of times products were bought together
FROM silver_orders.order_items oi1 -- Source: order items table
INNER JOIN silver_orders.order_items oi2 
    ON oi1.order_id = oi2.order_id -- Join order items on same order to find pairs
    AND oi1.product_id < oi2.product_id -- Avoid duplicate pairs and self-pairing
INNER JOIN silver_products.products p1 ON oi1.product_id = p1.product_id -- Join products for source product name
INNER JOIN silver_products.products p2 ON oi2.product_id = p2.product_id -- Join products for recommended product name
GROUP BY oi1.product_id, p1.product_name, oi2.product_id, p2.product_name -- Group by product pairs
HAVING COUNT(DISTINCT oi1.order_id) >= 2 -- Only include pairs bought together at least twice
ORDER BY times_bought_together DESC -- Order by times bought together descending
""")

# GOLD PAYMENT ANALYTICS

spark.sql("""
CREATE OR REPLACE TABLE gold_payment_analytics.payment_success_rates AS -- Create/replace payment success rates analytics table
SELECT 
    pt.payment_method, -- Payment method (e.g., credit card, paypal)
    COUNT(*) as total_transactions, -- Total number of transactions for each method
    SUM(CASE WHEN pt.payment_status = 'completed' THEN 1 ELSE 0 END) as successful_transactions, -- Number of successful transactions
    SUM(CASE WHEN pt.payment_status = 'failed' THEN 1 ELSE 0 END) as failed_transactions, -- Number of failed transactions
    (SUM(CASE WHEN pt.payment_status = 'completed' THEN 1 ELSE 0 END) * 100.0 / COUNT(*)) as success_rate -- Success rate percentage
FROM silver_payments.payment_transactions pt -- Source: cleaned payment transactions table
GROUP BY pt.payment_method -- Group by payment method
ORDER BY success_rate DESC -- Order by success rate descending
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_payment_analytics.gateway_performance AS -- Create/replace payment gateway performance analytics table
SELECT 
    g.gateway_name, -- Payment gateway name
    COUNT(DISTINCT pt.payment_id) as transaction_count, -- Number of transactions processed by gateway
    SUM(pt.amount) as total_amount_processed, -- Total amount processed by gateway
    SUM(f.fee_amount) as total_fees_collected, -- Total fees collected by gateway
    AVG(f.fee_amount) as avg_fee_per_transaction -- Average fee per transaction
FROM silver_payments.payment_gateways g -- Source: cleaned payment gateways table
LEFT JOIN silver_payments.payment_fees f ON g.gateway_id = f.gateway_id -- Join fees to gateways for fee metrics
LEFT JOIN silver_payments.payment_transactions pt ON f.payment_id = pt.payment_id -- Join transactions to fees for amount metrics
WHERE g.is_active = true -- Only include active gateways
GROUP BY g.gateway_name -- Group by gateway name
ORDER BY total_amount_processed DESC -- Order by total amount processed descending
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_payment_analytics.payment_method_distribution AS -- Create/replace payment method distribution analytics table
SELECT 
    pt.payment_method, -- Payment method
    pt.currency, -- Transaction currency
    COUNT(DISTINCT pt.payment_id) as transaction_count, -- Number of transactions for each method and currency
    SUM(pt.amount) as total_amount, -- Total amount for each method and currency
    AVG(pt.amount) as avg_transaction_amount -- Average transaction amount
FROM silver_payments.payment_transactions pt -- Source: cleaned payment transactions table
WHERE pt.payment_status = 'completed' -- Only include completed transactions
GROUP BY pt.payment_method, pt.currency -- Group by payment method and currency
ORDER BY total_amount DESC -- Order by total amount descending
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_payment_analytics.fraud_detection AS -- Create/replace fraud detection analytics table
SELECT 
    pt.payment_id, -- Payment identifier
    pt.order_id, -- Order identifier
    pt.payment_method, -- Payment method
    pt.amount, -- Payment amount
    pt.payment_status, -- Payment status
    CASE 
        WHEN pt.payment_status = 'failed' AND pt.amount > 500 THEN 'High Risk' -- High risk if failed and amount > 500
        WHEN pt.payment_status = 'failed' THEN 'Medium Risk' -- Medium risk if failed
        ELSE 'Low Risk' -- Low risk otherwise
    END as fraud_risk_level -- Categorize fraud risk level
FROM silver_payments.payment_transactions pt -- Source: cleaned payment transactions table
WHERE pt.payment_status IN ('failed', 'pending') -- Only include failed or pending transactions
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_payment_analytics.payment_trends AS -- Create/replace payment trends analytics table
SELECT 
    date_trunc('month', pt.payment_timestamp) as month, -- Truncate payment timestamp to month
    pt.payment_method, -- Payment method
    COUNT(DISTINCT pt.payment_id) as transaction_count, -- Number of transactions per month and method
    SUM(pt.amount) as total_amount, -- Total amount per month and method
    AVG(pt.amount) as avg_transaction_amount -- Average transaction amount per month and method
FROM silver_payments.payment_transactions pt -- Source: cleaned payment transactions table
WHERE pt.payment_status = 'completed' -- Only include completed transactions
GROUP BY date_trunc('month', pt.payment_timestamp), pt.payment_method -- Group by month and payment method
ORDER BY month, total_amount DESC -- Order by month and total amount descending
""")

# GOLD LOGISTICS ANALYTICS

spark.sql("""
CREATE OR REPLACE TABLE gold_logistics_analytics.delivery_performance AS -- Create/replace delivery performance analytics table
SELECT 
    st.carrier_name, -- Carrier name
    COUNT(DISTINCT st.shipment_id) as total_shipments, -- Total shipments for each carrier
    AVG(datediff(st.delivered_timestamp, st.shipped_timestamp)) as avg_delivery_days, -- Average delivery days for each carrier
    SUM(CASE WHEN st.shipment_status = 'delivered' THEN 1 ELSE 0 END) as delivered_count, -- Number of delivered shipments
    (SUM(CASE WHEN st.shipment_status = 'delivered' THEN 1 ELSE 0 END) * 100.0 / COUNT(*)) as delivery_rate -- Delivery rate percentage
FROM silver_shipments.shipment_tracking st -- Source: cleaned shipment tracking table
WHERE st.shipped_timestamp IS NOT NULL -- Only include shipments with shipped timestamp
GROUP BY st.carrier_name -- Group by carrier name
ORDER BY delivery_rate DESC -- Order by delivery rate descending
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_logistics_analytics.carrier_efficiency AS -- Create/replace carrier efficiency analytics table
SELECT 
    c.carrier_name, -- Carrier name
    c.service_level, -- Carrier service level
    COUNT(DISTINCT st.shipment_id) as shipment_count, -- Number of shipments for each carrier and service level
    AVG(sc.shipping_cost) as avg_shipping_cost, -- Average shipping cost for each carrier and service level
    SUM(sc.shipping_cost) as total_shipping_cost -- Total shipping cost for each carrier and service level
FROM silver_shipments.carriers c -- Source: cleaned carriers table
INNER JOIN silver_shipments.shipment_tracking st ON c.carrier_name = st.carrier_name -- Join tracking to carriers for shipment metrics
INNER JOIN silver_shipments.shipment_costs sc ON st.shipment_id = sc.shipment_id -- Join costs to tracking for cost metrics
WHERE c.is_active = true -- Only include active carriers
GROUP BY c.carrier_name, c.service_level -- Group by carrier and service level
ORDER BY shipment_count DESC -- Order by shipment count descending
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_logistics_analytics.shipping_cost_analysis AS -- Create/replace shipping cost analysis analytics table
SELECT 
    sa.country_code, -- Country code for shipment
    sc.shipping_method, -- Shipping method
    COUNT(DISTINCT sc.shipment_id) as shipment_count, -- Number of shipments for each country and method
    AVG(sc.shipping_cost) as avg_cost, -- Average shipping cost
    MIN(sc.shipping_cost) as min_cost, -- Minimum shipping cost
    MAX(sc.shipping_cost) as max_cost, -- Maximum shipping cost
    SUM(sc.shipping_cost) as total_cost -- Total shipping cost
FROM silver_shipments.shipment_costs sc -- Source: cleaned shipment costs table
INNER JOIN silver_shipments.shipment_addresses sa ON sc.shipment_id = sa.shipment_id -- Join addresses to costs for country metrics
GROUP BY sa.country_code, sc.shipping_method -- Group by country and shipping method
ORDER BY total_cost DESC -- Order by total cost descending
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_logistics_analytics.delivery_time_analysis AS -- Create/replace delivery time analysis analytics table
SELECT 
    date(st.shipped_timestamp) as ship_date, -- Shipment date
    st.carrier_name, -- Carrier name
    COUNT(DISTINCT st.shipment_id) as shipments, -- Number of shipments per date and carrier
    AVG(datediff(st.delivered_timestamp, st.shipped_timestamp)) as avg_delivery_days, -- Average delivery days
    MIN(datediff(st.delivered_timestamp, st.shipped_timestamp)) as min_delivery_days, -- Minimum delivery days
    MAX(datediff(st.delivered_timestamp, st.shipped_timestamp)) as max_delivery_days -- Maximum delivery days
FROM silver_shipments.shipment_tracking st -- Source: cleaned shipment tracking table
WHERE st.delivered_timestamp IS NOT NULL -- Only include delivered shipments
GROUP BY date(st.shipped_timestamp), st.carrier_name -- Group by shipment date and carrier
ORDER BY ship_date DESC -- Order by shipment date descending
""")

spark.sql("""
CREATE OR REPLACE TABLE gold_logistics_analytics.shipment_volume_trends AS -- Create/replace shipment volume trends analytics table
SELECT 
    date_trunc('month', st.shipped_timestamp) as month, -- Truncate shipped timestamp to month
    sa.country_code, -- Country code for shipment
    COUNT(DISTINCT st.shipment_id) as shipment_volume, -- Number of shipments per month and country
    SUM(sc.shipping_cost) as total_shipping_cost, -- Total shipping cost per month and country
    AVG(sc.shipping_cost) as avg_shipping_cost -- Average shipping cost per month and country
FROM silver_shipments.shipment_tracking st -- Source: cleaned shipment tracking table
INNER JOIN silver_shipments.shipment_addresses sa ON st.shipment_id = sa.shipment_id -- Join addresses to tracking for country metrics
INNER JOIN silver_shipments.shipment_costs sc ON st.shipment_id = sc.shipment_id -- Join costs to tracking for cost metrics
GROUP BY date_trunc('month', st.shipped_timestamp), sa.country_code -- Group by month and country
ORDER BY month, shipment_volume DESC -- Order by month and shipment volume descending
""")

print("✓ Gold Product, Payment & Logistics Analytics tables created (15 tables)") # Confirmation message for table creation

# COMMAND ----------

# DBTITLE 1,Gold Layer - Feedback Analytics
# GOLD FEEDBACK ANALYTICS

# Create review sentiment analytics table in Gold layer
spark.sql("""
CREATE OR REPLACE TABLE gold_feedback_analytics.review_sentiment AS
SELECT 
    r.review_id, -- Unique review identifier
    r.product_id, -- Product reference
    p.product_name, -- Product name
    r.rating, -- Review rating
    r.review_text, -- Review text
    CASE 
        WHEN r.rating >= 4 THEN 'Positive' -- Classify sentiment as Positive for rating >= 4
        WHEN r.rating = 3 THEN 'Neutral' -- Classify sentiment as Neutral for rating = 3
        ELSE 'Negative' -- Classify sentiment as Negative for rating < 3
    END as sentiment, -- Sentiment classification
    r.is_verified, -- Verified purchase flag
    r.review_date -- Review date
FROM silver_reviews.reviews r -- Source: cleaned reviews table in Silver layer
INNER JOIN silver_products.products p ON r.product_id = p.product_id -- Join products to reviews for product name
""")

# Create rating distribution analytics table in Gold layer
spark.sql("""
CREATE OR REPLACE TABLE gold_feedback_analytics.rating_distribution AS
SELECT 
    p.product_id, -- Unique product identifier
    p.product_name, -- Product name
    p.category, -- Product category
    COUNT(r.review_id) as total_reviews, -- Total number of reviews for product
    AVG(r.rating) as avg_rating, -- Average rating for product
    SUM(CASE WHEN r.rating = 5 THEN 1 ELSE 0 END) as five_star_count, -- Count of 5-star reviews
    SUM(CASE WHEN r.rating = 4 THEN 1 ELSE 0 END) as four_star_count, -- Count of 4-star reviews
    SUM(CASE WHEN r.rating = 3 THEN 1 ELSE 0 END) as three_star_count, -- Count of 3-star reviews
    SUM(CASE WHEN r.rating = 2 THEN 1 ELSE 0 END) as two_star_count, -- Count of 2-star reviews
    SUM(CASE WHEN r.rating = 1 THEN 1 ELSE 0 END) as one_star_count -- Count of 1-star reviews
FROM silver_products.products p -- Source: cleaned products table in Silver layer
LEFT JOIN silver_reviews.reviews r ON p.product_id = r.product_id -- Join reviews to products for rating metrics
GROUP BY p.product_id, p.product_name, p.category -- Group by product for aggregation
""")

# Create product feedback summary analytics table in Gold layer
spark.sql("""
CREATE OR REPLACE TABLE gold_feedback_analytics.product_feedback_summary AS
SELECT 
    p.product_id, -- Unique product identifier
    p.product_name, -- Product name
    COUNT(DISTINCT r.review_id) as review_count, -- Count of unique reviews for product
    AVG(r.rating) as avg_overall_rating, -- Average overall rating for product
    AVG(rt.quality_rating) as avg_quality_rating, -- Average quality rating from detailed ratings
    AVG(rt.value_rating) as avg_value_rating, -- Average value rating from detailed ratings
    AVG(rt.delivery_rating) as avg_delivery_rating, -- Average delivery rating from detailed ratings
    COUNT(DISTINCT rv.vote_id) as total_votes, -- Total number of votes for product reviews
    SUM(CASE WHEN rv.vote_type = 'helpful' THEN 1 ELSE 0 END) as helpful_votes -- Count of helpful votes
FROM silver_products.products p -- Source: cleaned products table in Silver layer
LEFT JOIN silver_reviews.reviews r ON p.product_id = r.product_id -- Join reviews to products
LEFT JOIN silver_reviews.ratings rt ON r.review_id = rt.review_id -- Join detailed ratings to reviews
LEFT JOIN silver_reviews.review_votes rv ON r.review_id = rv.review_id -- Join votes to reviews
GROUP BY p.product_id, p.product_name -- Group by product for aggregation
""")

# Create review trends analytics table in Gold layer
spark.sql("""
CREATE OR REPLACE TABLE gold_feedback_analytics.review_trends AS
SELECT 
    date_trunc('month', r.review_date) as month, -- Truncate review date to month for time-series analysis
    COUNT(DISTINCT r.review_id) as review_count, -- Count of unique reviews per month
    AVG(r.rating) as avg_rating, -- Average rating per month
    SUM(CASE WHEN r.rating >= 4 THEN 1 ELSE 0 END) as positive_reviews, -- Count of positive reviews per month
    SUM(CASE WHEN r.rating <= 2 THEN 1 ELSE 0 END) as negative_reviews, -- Count of negative reviews per month
    (SUM(CASE WHEN r.rating >= 4 THEN 1 ELSE 0 END) * 100.0 / COUNT(*)) as positive_review_rate -- Positive review rate percentage
FROM silver_reviews.reviews r -- Source: cleaned reviews table in Silver layer
GROUP BY date_trunc('month', r.review_date) -- Group by month for aggregation
ORDER BY month -- Order results by month
""")

# Create customer satisfaction analytics table in Gold layer
spark.sql("""
CREATE OR REPLACE TABLE gold_feedback_analytics.customer_satisfaction AS
SELECT 
    u.user_id, -- Unique user identifier
    u.first_name || ' ' || u.last_name as customer_name, -- Concatenate first and last name for customer name
    COUNT(DISTINCT r.review_id) as reviews_written, -- Count of reviews written by user
    AVG(r.rating) as avg_rating_given, -- Average rating given by user
    COUNT(DISTINCT CASE WHEN r.rating >= 4 THEN r.review_id END) as positive_reviews_count, -- Count of positive reviews written by user
    CASE 
        WHEN AVG(r.rating) >= 4 THEN 'Satisfied' -- Satisfaction level based on average rating
        WHEN AVG(r.rating) >= 3 THEN 'Neutral'
        ELSE 'Unsatisfied'
    END as satisfaction_level -- Satisfaction classification
FROM silver_users.users u -- Source: cleaned users table in Silver layer
LEFT JOIN silver_reviews.reviews r ON u.user_id = r.user_id -- Join reviews to users for satisfaction metrics
GROUP BY u.user_id, u.first_name, u.last_name -- Group by user for aggregation
HAVING COUNT(DISTINCT r.review_id) > 0 -- Only include users who have written reviews
""")

print("✓ Gold Feedback Analytics tables created (5 tables)") # Confirmation message for table creation
print("\n" + "="*80) # Print separator for readability
print("COMPLETE: All 90 tables created across Bronze, Silver, and Gold layers!") # Final completion message
print("="*80) # Print separator for readability
print("\nBronze Layer: 30 tables (raw data with quality issues)") # Bronze layer summary
print("Silver Layer: 30 tables (cleaned and standardized data)") # Silver layer summary
print("Gold Layer: 30 tables (aggregated analytics-ready data)") # Gold layer summary
print("\nYou can now practice transformations between layers!") # Practice prompt for user

# COMMAND ----------

# DBTITLE 1,Quick Reference - Table Catalog
# MAGIC %md
# MAGIC ## 📚 Table Catalog - Quick Reference
# MAGIC
# MAGIC ### Bronze Layer (Raw Data - 30 tables)
# MAGIC
# MAGIC **Users Domain (5 tables):**
# MAGIC * `bronze_users.user_raw` - User accounts with quality issues
# MAGIC * `bronze_users.user_profiles_raw` - User profile information
# MAGIC * `bronze_users.user_addresses_raw` - User addresses
# MAGIC * `bronze_users.user_preferences_raw` - Notification preferences
# MAGIC * `bronze_users.user_activity_raw` - User activity logs
# MAGIC
# MAGIC **Orders Domain (5 tables):**
# MAGIC * `bronze_orders.orders_raw` - Order transactions
# MAGIC * `bronze_orders.order_items_raw` - Order line items
# MAGIC * `bronze_orders.order_status_raw` - Order status history
# MAGIC * `bronze_orders.order_refunds_raw` - Refund requests
# MAGIC * `bronze_orders.order_discounts_raw` - Discount applications
# MAGIC
# MAGIC **Products Domain (5 tables):**
# MAGIC * `bronze_products.products_raw` - Product catalog
# MAGIC * `bronze_products.product_categories_raw` - Product categories
# MAGIC * `bronze_products.product_inventory_raw` - Inventory levels
# MAGIC * `bronze_products.product_pricing_raw` - Pricing history
# MAGIC * `bronze_products.product_attributes_raw` - Product attributes
# MAGIC
# MAGIC **Payments Domain (5 tables):**
# MAGIC * `bronze_payments.payment_transactions_raw` - Payment transactions
# MAGIC * `bronze_payments.payment_methods_raw` - Customer payment methods
# MAGIC * `bronze_payments.payment_gateways_raw` - Payment gateway configs
# MAGIC * `bronze_payments.payment_refunds_raw` - Payment refunds
# MAGIC * `bronze_payments.payment_fees_raw` - Transaction fees
# MAGIC
# MAGIC **Shipments Domain (5 tables):**
# MAGIC * `bronze_shipments.shipment_tracking_raw` - Shipment tracking
# MAGIC * `bronze_shipments.shipment_carriers_raw` - Carrier information
# MAGIC * `bronze_shipments.shipment_addresses_raw` - Shipping addresses
# MAGIC * `bronze_shipments.shipment_events_raw` - Shipment events
# MAGIC * `bronze_shipments.shipment_costs_raw` - Shipping costs
# MAGIC
# MAGIC **Reviews Domain (5 tables):**
# MAGIC * `bronze_reviews.reviews_raw` - Customer reviews
# MAGIC * `bronze_reviews.review_ratings_raw` - Detailed ratings
# MAGIC * `bronze_reviews.review_responses_raw` - Seller responses
# MAGIC * `bronze_reviews.review_votes_raw` - Helpful votes
# MAGIC * `bronze_reviews.review_moderation_raw` - Moderation status
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Silver Layer (Cleaned Data - 30 tables)
# MAGIC
# MAGIC **Users Domain (5 tables):**
# MAGIC * `silver_users.users` - Standardized user accounts
# MAGIC * `silver_users.user_profiles` - Clean profile data
# MAGIC * `silver_users.user_addresses` - Validated addresses
# MAGIC * `silver_users.user_preferences` - Normalized preferences
# MAGIC * `silver_users.user_activity` - Clean activity logs
# MAGIC
# MAGIC **Orders Domain (5 tables):**
# MAGIC * `silver_orders.orders` - Clean order data
# MAGIC * `silver_orders.order_items` - Validated line items
# MAGIC * `silver_orders.order_status_history` - Status tracking
# MAGIC * `silver_orders.refunds` - Processed refunds
# MAGIC * `silver_orders.discounts_applied` - Applied discounts
# MAGIC
# MAGIC **Products Domain (5 tables):**
# MAGIC * `silver_products.products` - Clean product catalog
# MAGIC * `silver_products.product_categories` - Deduplicated categories
# MAGIC * `silver_products.product_inventory` - Current inventory
# MAGIC * `silver_products.product_pricing_history` - Pricing data
# MAGIC * `silver_products.product_attributes` - Product specs
# MAGIC
# MAGIC **Payments Domain (5 tables):**
# MAGIC * `silver_payments.payment_transactions` - Clean transactions
# MAGIC * `silver_payments.payment_methods` - Validated methods
# MAGIC * `silver_payments.payment_gateways` - Active gateways
# MAGIC * `silver_payments.payment_refunds` - Refund records
# MAGIC * `silver_payments.payment_fees` - Fee calculations
# MAGIC
# MAGIC **Shipments Domain (5 tables):**
# MAGIC * `silver_shipments.shipment_tracking` - Tracking info
# MAGIC * `silver_shipments.carriers` - Carrier master data
# MAGIC * `silver_shipments.shipment_addresses` - Clean ship addresses
# MAGIC * `silver_shipments.shipment_events` - Event timeline
# MAGIC * `silver_shipments.shipment_costs` - Shipping costs
# MAGIC
# MAGIC **Reviews Domain (5 tables):**
# MAGIC * `silver_reviews.reviews` - Validated reviews
# MAGIC * `silver_reviews.ratings` - Rating breakdowns
# MAGIC * `silver_reviews.review_responses` - Clean responses
# MAGIC * `silver_reviews.review_votes` - Vote counts
# MAGIC * `silver_reviews.review_status` - Review status
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Gold Layer (Analytics - 30 tables)
# MAGIC
# MAGIC **Customer Analytics (5 tables):**
# MAGIC * `gold_customer_analytics.customer_ltv` - Lifetime value analysis
# MAGIC * `gold_customer_analytics.customer_segments` - Value & frequency segments
# MAGIC * `gold_customer_analytics.customer_cohorts` - Cohort analysis
# MAGIC * `gold_customer_analytics.customer_churn` - Churn prediction
# MAGIC * `gold_customer_analytics.customer_engagement` - Engagement metrics
# MAGIC
# MAGIC **Sales Analytics (5 tables):**
# MAGIC * `gold_sales_analytics.daily_sales` - Daily sales summary
# MAGIC * `gold_sales_analytics.product_performance` - Product sales performance
# MAGIC * `gold_sales_analytics.revenue_trends` - Monthly revenue trends
# MAGIC * `gold_sales_analytics.discount_effectiveness` - Discount ROI
# MAGIC * `gold_sales_analytics.refund_analysis` - Refund patterns
# MAGIC
# MAGIC **Product Analytics (5 tables):**
# MAGIC * `gold_product_analytics.product_popularity` - Popularity rankings
# MAGIC * `gold_product_analytics.inventory_turnover` - Stock management
# MAGIC * `gold_product_analytics.pricing_optimization` - Margin analysis
# MAGIC * `gold_product_analytics.category_performance` - Category metrics
# MAGIC * `gold_product_analytics.product_recommendations` - Frequently bought together
# MAGIC
# MAGIC **Payment Analytics (5 tables):**
# MAGIC * `gold_payment_analytics.payment_success_rates` - Success rates by method
# MAGIC * `gold_payment_analytics.gateway_performance` - Gateway comparison
# MAGIC * `gold_payment_analytics.payment_method_distribution` - Payment mix
# MAGIC * `gold_payment_analytics.fraud_detection` - Risk assessment
# MAGIC * `gold_payment_analytics.payment_trends` - Payment trends
# MAGIC
# MAGIC **Logistics Analytics (5 tables):**
# MAGIC * `gold_logistics_analytics.delivery_performance` - Carrier performance
# MAGIC * `gold_logistics_analytics.carrier_efficiency` - Cost efficiency
# MAGIC * `gold_logistics_analytics.shipping_cost_analysis` - Cost by region
# MAGIC * `gold_logistics_analytics.delivery_time_analysis` - Delivery times
# MAGIC * `gold_logistics_analytics.shipment_volume_trends` - Volume trends
# MAGIC
# MAGIC **Feedback Analytics (5 tables):**
# MAGIC * `gold_feedback_analytics.review_sentiment` - Sentiment classification
# MAGIC * `gold_feedback_analytics.rating_distribution` - Star rating breakdown
# MAGIC * `gold_feedback_analytics.product_feedback_summary` - Product feedback
# MAGIC * `gold_feedback_analytics.review_trends` - Review trends over time
# MAGIC * `gold_feedback_analytics.customer_satisfaction` - Satisfaction scores
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### 🎯 Practice Ideas
# MAGIC
# MAGIC 1. **Bronze → Silver:** Fix data quality issues (nulls, case sensitivity, duplicates)
# MAGIC 2. **Silver → Gold:** Create aggregations and business metrics
# MAGIC 3. **Join Practice:** Combine tables across domains
# MAGIC 4. **Window Functions:** Calculate running totals, ranks, moving averages
# MAGIC 5. **Date Analysis:** Cohort analysis, time-series trends