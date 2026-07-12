from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Dimension Tables

@dp.materialized_view(
    comment="Customer dimension table with current customer attributes"
)
def dim_customers():
    return (
        spark.read.table("silver_customers")
        .select(
            F.col("customer_id"),
            F.col("customer_name"),
            F.col("email"),
            F.col("city"),
            F.col("processed_at").alias("last_updated")
        )
    )

@dp.materialized_view(
    comment="Product dimension table with current product attributes and pricing"
)
def dim_products():
    return (
        spark.read.table("silver_products")
        .select(
            F.col("product_id"),
            F.col("product_name"),
            F.col("price").alias("current_price"),
            F.col("processed_at").alias("last_updated")
        )
    )

# Fact Table

@dp.materialized_view(
    comment="Sales fact table with order transactions and denormalized dimensions"
)
def fact_sales():
    orders = spark.read.table("silver_orders")
    customers = spark.read.table("silver_customers")
    products = spark.read.table("silver_products")
    
    return (
        orders
        .join(customers, orders.customer_id == customers.customer_id, "inner")
        .join(products, orders.product_id == products.product_id, "inner")
        .select(
            # Fact table primary key
            F.col("order_id").alias("sales_id"),
            
            # Foreign keys to dimensions
            orders.customer_id,
            orders.product_id,
            
            # Date dimension (can be used for time-based analysis)
            F.col("order_date"),
            F.year("order_date").alias("order_year"),
            F.month("order_date").alias("order_month"),
            F.dayofmonth("order_date").alias("order_day"),
            
            # Measures
            F.col("quantity"),
            products.price.alias("unit_price"),
            (F.col("quantity") * products.price).alias("total_amount"),
            
            # Denormalized dimension attributes for easy querying
            F.col("customer_name"),
            F.col("city").alias("customer_city"),
            F.col("product_name"),
            
            # Audit columns
            F.current_timestamp().alias("created_at")
        )
    )

# Analytics Views

@dp.materialized_view(
    comment="Sales summary by customer with total revenue and order counts"
)
def sales_by_customer():
    return (
        spark.read.table("fact_sales")
        .groupBy("customer_id", "customer_name", "customer_city")
        .agg(
            F.count("sales_id").alias("total_orders"),
            F.sum("quantity").alias("total_items_purchased"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("total_amount").alias("avg_order_value"),
            F.min("order_date").alias("first_order_date"),
            F.max("order_date").alias("last_order_date")
        )
        .orderBy(F.desc("total_revenue"))
    )

@dp.materialized_view(
    comment="Sales summary by product with revenue and quantity metrics"
)
def sales_by_product():
    return (
        spark.read.table("fact_sales")
        .groupBy("product_id", "product_name", "unit_price")
        .agg(
            F.count("sales_id").alias("total_orders"),
            F.sum("quantity").alias("total_quantity_sold"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("quantity").alias("avg_quantity_per_order"),
            F.min("order_date").alias("first_sale_date"),
            F.max("order_date").alias("last_sale_date")
        )
        .orderBy(F.desc("total_revenue"))
    )

@dp.materialized_view(
    comment="Daily sales metrics aggregated by date"
)
def sales_by_date():
    return (
        spark.read.table("fact_sales")
        .groupBy("order_date", "order_year", "order_month", "order_day")
        .agg(
            F.count("sales_id").alias("total_orders"),
            F.sum("quantity").alias("total_items_sold"),
            F.sum("total_amount").alias("daily_revenue"),
            F.avg("total_amount").alias("avg_order_value"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.countDistinct("product_id").alias("unique_products")
        )
        .orderBy("order_date")
    )
