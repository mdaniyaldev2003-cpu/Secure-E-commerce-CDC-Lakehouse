from pyspark.sql import SparkSession, functions as F

BASE = "/opt/project/storage/silver/historical"
GOLD = "/opt/project/storage/gold"

spark = (
    SparkSession.builder
    .appName("Gold-Analytics-Quality-Checks")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

def read(path):
    return spark.read.format("delta").load(path)

def total(df, column):
    return df.agg(F.sum(column)).first()[0] or 0

def check(name, actual, expected, tolerance=0.01):
    passed = abs(float(actual) - float(expected)) <= tolerance
    print(f"{'PASS' if passed else 'FAIL'}: {name}")
    print(f"      Actual: {actual} | Expected: {expected}")
    return passed

orders = read(f"{BASE}/orders")
items = read(f"{BASE}/order_items")
payments = read(f"{BASE}/payments")

facts = read(f"{GOLD}/order_facts")
monthly = read(f"{GOLD}/monthly_sales")
category = read(f"{GOLD}/category_sales")
seller = read(f"{GOLD}/seller_performance")
payment_summary = read(f"{GOLD}/payment_method_summary")

results = []

# Order fact cardinality
results.append(check(
    "One Gold fact row per order",
    facts.count(),
    orders.count()
))

results.append(check(
    "No duplicate order IDs",
    facts.select("order_id").distinct().count(),
    facts.count()
))

# Order item aggregation
results.append(check(
    "Total order items",
    total(facts, "items_count"),
    items.count()
))

expected_product = total(items, "price")
expected_freight = total(items, "freight_value")

results.append(check(
    "Merchandise revenue",
    total(facts, "merchandise_revenue"),
    expected_product
))

results.append(check(
    "Freight revenue",
    total(facts, "freight_revenue"),
    expected_freight
))

# Payment reconciliation
results.append(check(
    "Payment total",
    total(facts, "payment_total"),
    total(payments, "payment_value")
))

# Monthly reconciliation
results.append(check(
    "Monthly order count",
    total(monthly, "total_orders"),
    facts.count()
))

results.append(check(
    "Monthly gross sales",
    total(monthly, "gross_sales"),
    total(facts, "gross_sales")
))

# Category and seller reconciliation
results.append(check(
    "Category item count",
    total(category, "items_sold"),
    items.count()
))

results.append(check(
    "Seller item count",
    total(seller, "items_sold"),
    items.count()
))

results.append(check(
    "Category product revenue",
    total(category, "product_revenue"),
    expected_product
))

results.append(check(
    "Seller product revenue",
    total(seller, "product_revenue"),
    expected_product
))

# Payment summary reconciliation
results.append(check(
    "Payment record count",
    total(payment_summary, "payment_records"),
    payments.count()
))

results.append(check(
    "Payment method total",
    total(payment_summary, "total_payment_value"),
    total(payments, "payment_value")
))

print("\n==============================")
print("GOLD QUALITY SUMMARY")
print("==============================")
print(f"Passed: {sum(results)} / {len(results)}")

if not all(results):
    print("Gold quality checks FAILED.")
else:
    print("ALL GOLD QUALITY CHECKS PASSED.")

spark.stop()

if not all(results):
    raise SystemExit(1)
