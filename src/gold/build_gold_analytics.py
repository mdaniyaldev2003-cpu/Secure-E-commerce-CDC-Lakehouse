from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, coalesce, count, countDistinct,
    sum as F_sum, avg, max as F_max,
    when, date_format, round as F_round
)

BASE = "/opt/project/storage/silver/historical"
GOLD = "/opt/project/storage/gold"


def read_silver(table):
    return spark.read.format("delta").load(f"{BASE}/{table}")


def save_gold(df, table):
    path = f"{GOLD}/{table}"

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(path)
    )

    saved = spark.read.format("delta").load(path)
    print(f"SUCCESS: {table} | Rows: {saved.count():,}")


spark = (
    SparkSession.builder
    .appName("Secure-Ecommerce-Gold-Analytics")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Load protected Silver datasets
orders = read_silver("orders")
items = read_silver("order_items")
payments = read_silver("payments")

# Aggregate order items BEFORE joining payments.
# This prevents many-to-many row multiplication.
item_metrics = (
    items.groupBy("order_id")
    .agg(
        count("*").alias("items_count"),
        F_sum("price").alias("merchandise_revenue"),
        F_sum("freight_value").alias("freight_revenue")
    )
    .withColumn(
        "gross_sales",
        coalesce(col("merchandise_revenue"), lit(0)) +
        coalesce(col("freight_revenue"), lit(0))
    )
)

# Aggregate payments separately by order.
payment_metrics = (
    payments.groupBy("order_id")
    .agg(
        F_sum("payment_value").alias("payment_total"),
        count("*").alias("payment_records"),
        F_max("payment_installments").alias("max_installments")
    )
)

# Create one row per order.
order_facts = (
    orders
    .join(item_metrics, "order_id", "left")
    .join(payment_metrics, "order_id", "left")
    .fillna({
        "items_count": 0,
        "merchandise_revenue": 0,
        "freight_revenue": 0,
        "gross_sales": 0,
        "payment_total": 0,
        "payment_records": 0,
        "max_installments": 0
    })
    .withColumn(
        "purchase_month",
        coalesce(
            date_format("order_purchase_timestamp", "yyyy-MM"),
            lit("UNKNOWN")
        )
    )
    .select(
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "purchase_month",
        "items_count",
        "merchandise_revenue",
        "freight_revenue",
        "gross_sales",
        "payment_total",
        "payment_records",
        "max_installments"
    )
)

save_gold(order_facts, "order_facts")

# Monthly sales analytics
monthly_sales = (
    order_facts.groupBy("purchase_month")
    .agg(
        countDistinct("order_id").alias("total_orders"),
        F_sum("items_count").alias("total_items"),
        F_sum("merchandise_revenue").alias("merchandise_revenue"),
        F_sum("freight_revenue").alias("freight_revenue"),
        F_sum("gross_sales").alias("gross_sales"),
        F_sum("payment_total").alias("total_payments"),
        F_sum(
            when(col("order_status") == "delivered", 1).otherwise(0)
        ).alias("delivered_orders"),
        F_sum(
            when(col("order_status") == "canceled", 1).otherwise(0)
        ).alias("cancelled_orders")
    )
)

save_gold(monthly_sales, "monthly_sales")

# Product category analytics
products = read_silver("products").select(
    "product_id", "product_category_name"
)

translations = read_silver("product_category_translation").select(
    "product_category_name",
    "product_category_name_english"
)

category_items = (
    items
    .join(products, "product_id", "left")
    .join(translations, "product_category_name", "left")
    .withColumn(
        "category_name",
        coalesce(
            col("product_category_name_english"),
            col("product_category_name"),
            lit("unknown")
        )
    )
)

category_sales = (
    category_items.groupBy("category_name")
    .agg(
        count("*").alias("items_sold"),
        countDistinct("order_id").alias("total_orders"),
        F_sum("price").alias("product_revenue"),
        F_sum("freight_value").alias("freight_revenue"),
        F_round(avg("price"), 2).alias("average_item_price")
    )
)

save_gold(category_sales, "category_sales")

# Seller performance
sellers = read_silver("sellers").select(
    "seller_id", "seller_state"
)

seller_items = items.join(sellers, "seller_id", "left")

seller_performance = (
    seller_items.groupBy("seller_id", "seller_state")
    .agg(
        count("*").alias("items_sold"),
        countDistinct("order_id").alias("total_orders"),
        F_sum("price").alias("product_revenue"),
        F_sum("freight_value").alias("freight_revenue")
    )
)

seller_performance = seller_performance.withColumn(
    "gross_sales",
    coalesce(col("product_revenue"), lit(0)) +
    coalesce(col("freight_revenue"), lit(0))
)

save_gold(seller_performance, "seller_performance")

# Payment method analytics
payment_summary = (
    payments
    .withColumn(
        "payment_type",
        coalesce(col("payment_type"), lit("unknown"))
    )
    .groupBy("payment_type")
    .agg(
        count("*").alias("payment_records"),
        countDistinct("order_id").alias("total_orders"),
        F_sum("payment_value").alias("total_payment_value"),
        F_round(avg("payment_installments"), 2).alias(
            "average_installments"
        )
    )
)

save_gold(payment_summary, "payment_method_summary")

print("\nAll five Gold analytics tables created successfully.")

spark.stop()
