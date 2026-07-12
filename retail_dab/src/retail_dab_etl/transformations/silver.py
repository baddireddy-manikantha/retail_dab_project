from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

@dp.table(
    comment="Cleaned customer data with validated records"
)
@dp.expect_or_drop("non_null_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("valid_email_format", "email IS NOT NULL AND email LIKE '%@%'")
@dp.expect_or_drop("valid_name", "customer_name IS NOT NULL AND LENGTH(customer_name) > 0")
def silver_customers():
    return (
        spark.readStream.table("bronze_customers")
        .filter("CustomerID IS NOT NULL")
        .filter("Email IS NOT NULL AND Email LIKE '%@%'")
        .filter("Name IS NOT NULL AND LENGTH(TRIM(Name)) > 0")
        .select(
            F.col("CustomerID").cast("integer").alias("customer_id"),
            F.trim(F.col("Name")).alias("customer_name"),
            F.lower(F.trim(F.col("Email"))).alias("email"),
            F.trim(F.col("City")).alias("city"),
            F.current_timestamp().alias("processed_at")
        )
    )

@dp.table(
    comment="Cleaned product data with proper price formatting"
)
@dp.expect_or_drop("non_null_product_id", "product_id IS NOT NULL")
@dp.expect_or_drop("valid_product_name", "product_name IS NOT NULL AND LENGTH(product_name) > 0")
@dp.expect_or_drop("valid_price", "price IS NOT NULL AND price > 0")
def silver_products():
    return (
        spark.readStream.table("bronze_products")
        .filter("ProductID IS NOT NULL")
        .filter("ProductName IS NOT NULL AND LENGTH(TRIM(ProductName)) > 0")
        .filter("Price IS NOT NULL AND Price > 0")
        .select(
            F.col("ProductID").cast("integer").alias("product_id"),
            F.trim(F.col("ProductName")).alias("product_name"),
            F.col("Price").cast(DecimalType(10, 2)).alias("price"),
            F.current_timestamp().alias("processed_at")
        )
    )

@dp.table(
    comment="Cleaned order data with proper date formatting"
)
@dp.expect_or_drop("non_null_order_id", "order_id IS NOT NULL")
@dp.expect_or_drop("non_null_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("non_null_product_id", "product_id IS NOT NULL")
@dp.expect_or_drop("valid_quantity", "quantity IS NOT NULL AND quantity > 0")
@dp.expect_or_drop("valid_order_date", "order_date IS NOT NULL")
def silver_orders():
    return (
        spark.readStream.table("bronze_orders")
        .filter("OrderID IS NOT NULL")
        .filter("CustomerID IS NOT NULL")
        .filter("ProductID IS NOT NULL")
        .filter("Quantity IS NOT NULL AND Quantity > 0")
        .filter("OrderDate IS NOT NULL")
        .select(
            F.col("OrderID").cast("integer").alias("order_id"),
            F.col("CustomerID").cast("integer").alias("customer_id"),
            F.col("ProductID").cast("integer").alias("product_id"),
            F.col("Quantity").cast("integer").alias("quantity"),
            F.to_date(F.col("OrderDate"), "dd-MM-yyyy").alias("order_date"),
            F.current_timestamp().alias("processed_at")
        )
    )
