from pyspark import pipelines as dp
from pyspark.sql import functions as F




@dp.table(
    comment="Raw customer data from CSV files"
)
@dp.expect("valid_customer_id", "CustomerID IS NOT NULL")
@dp.expect("valid_email", "Email IS NOT NULL AND Email LIKE '%@%'")
@dp.expect("valid_name", "Name IS NOT NULL AND LENGTH(Name) > 0")
def bronze_customers():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .option("pathGlobFilter", "customers*.csv")
        .load("/Volumes/retail/retail_sch/retail_input_files/")
    )

@dp.table(
    comment="Raw product data from CSV files"
)
@dp.expect("valid_product_id", "ProductID IS NOT NULL")
@dp.expect("valid_price", "Price IS NOT NULL AND Price > 0")
@dp.expect("valid_product_name", "ProductName IS NOT NULL AND LENGTH(ProductName) > 0")
def bronze_products():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .option("pathGlobFilter", "products*.csv")
        .load("/Volumes/retail/retail_sch/retail_input_files/")
    )

@dp.table(
    comment="Raw order data from CSV files"
)
@dp.expect("valid_order_id", "OrderID IS NOT NULL")
@dp.expect("valid_customer_id", "CustomerID IS NOT NULL")
@dp.expect("valid_product_id", "ProductID IS NOT NULL")
@dp.expect("valid_quantity", "Quantity IS NOT NULL AND Quantity > 0")
@dp.expect("valid_order_date", "OrderDate IS NOT NULL")
def bronze_orders():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .option("pathGlobFilter", "orders*.csv")
        .load("/Volumes/retail/retail_sch/retail_input_files/")
    )

@dp.table(
    comment="Quarantine table for invalid records from all bronze tables"
)
def quarantine_invalid_records():
    # Invalid customers
    invalid_customers = (
        spark.readStream.table("bronze_customers")
        .filter(
            "(CustomerID IS NULL) OR "
            "(Email IS NULL OR Email NOT LIKE '%@%') OR "
            "(Name IS NULL OR LENGTH(Name) = 0)"
        )
        .withColumn("source_table", F.lit("bronze_customers"))
        .withColumn("validation_failure", 
            F.when(F.col("CustomerID").isNull(), "CustomerID is NULL")
            .when((F.col("Email").isNull()) | (~F.col("Email").like("%@%")), "Invalid Email")
            .when((F.col("Name").isNull()) | (F.length("Name") == 0), "Invalid Name")
            .otherwise("Unknown")
        )
        .withColumn("record_data", F.to_json(F.struct("*")))
        .select("source_table", "validation_failure", "record_data")
    )
    
    # Invalid products
    invalid_products = (
        spark.readStream.table("bronze_products")
        .filter(
            "(ProductID IS NULL) OR "
            "(Price IS NULL OR Price <= 0) OR "
            "(ProductName IS NULL OR LENGTH(ProductName) = 0)"
        )
        .withColumn("source_table", F.lit("bronze_products"))
        .withColumn("validation_failure",
            F.when(F.col("ProductID").isNull(), "ProductID is NULL")
            .when((F.col("Price").isNull()) | (F.col("Price") <= 0), "Invalid Price")
            .when((F.col("ProductName").isNull()) | (F.length("ProductName") == 0), "Invalid ProductName")
            .otherwise("Unknown")
        )
        .withColumn("record_data", F.to_json(F.struct("*")))
        .select("source_table", "validation_failure", "record_data")
    )
    
    # Invalid orders
    invalid_orders = (
        spark.readStream.table("bronze_orders")
        .filter(
            "(OrderID IS NULL) OR "
            "(CustomerID IS NULL) OR "
            "(ProductID IS NULL) OR "
            "(Quantity IS NULL OR Quantity <= 0) OR "
            "(OrderDate IS NULL)"
        )
        .withColumn("source_table", F.lit("bronze_orders"))
        .withColumn("validation_failure",
            F.when(F.col("OrderID").isNull(), "OrderID is NULL")
            .when(F.col("CustomerID").isNull(), "CustomerID is NULL")
            .when(F.col("ProductID").isNull(), "ProductID is NULL")
            .when((F.col("Quantity").isNull()) | (F.col("Quantity") <= 0), "Invalid Quantity")
            .when(F.col("OrderDate").isNull(), "OrderDate is NULL")
            .otherwise("Unknown")
        )
        .withColumn("record_data", F.to_json(F.struct("*")))
        .select("source_table", "validation_failure", "record_data")
    )
    
    # Union all invalid records
    return invalid_customers.union(invalid_products).union(invalid_orders)
