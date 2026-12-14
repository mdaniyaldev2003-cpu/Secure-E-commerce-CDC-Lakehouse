"""Build analytical Gold Delta tables from the Silver Olist baseline."""
from __future__ import annotations

import os
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    root = Path(os.getenv("DELTA_ROOT", "/opt/project/storage"))
    base = root / "silver" / "snapshot"
    gold = root / "gold"
    spark = (SparkSession.builder.appName("build-ecommerce-gold-models")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())

    def read_table(name):
        path = str(base / name)
        return spark.read.format("delta").load(path)

    try:
        orders = read_table("orders").alias("o")
        items = read_table("order_items").alias("i")
        products = read_table("products").alias("p")
        customers = read_table("customers").alias("c")
        payments = (read_table("payments")
                    .groupBy("order_id")
                    .agg(F.sum("payment_value").alias("payment_total"),
                         F.count("payment_sequential").alias("payment_count"))).alias("pay")
        translations = read_table("product_category_translation").alias("tr")

        fact_items = (items.join(orders, F.col("i.order_id") == F.col("o.order_id"), "inner")
                      .join(products, F.col("i.product_id") == F.col("p.product_id"), "left")
                      .join(customers, F.col("o.customer_id") == F.col("c.customer_id"), "left")
                      .join(translations, F.col("p.product_category_name") == F.col("tr.product_category_name"), "left")
                      .select(
                          F.col("i.order_id"), F.col("i.order_item_id"),
                          F.col("o.customer_id"), F.col("c.customer_unique_id"),
                          F.col("i.product_id"), F.col("p.product_category_name"),
                          F.col("tr.product_category_name_english"), F.col("i.seller_id"),
                          F.col("o.order_status"), F.col("o.order_purchase_timestamp"),
                          F.col("i.price").cast("decimal(12,2)"),
                          F.col("i.freight_value").cast("decimal(12,2)"),
                          (F.col("i.price") + F.col("i.freight_value")).cast("decimal(12,2)").alias("item_gross_value"),
                          F.col("c.customer_city"), F.col("c.customer_state")
                      ))
        fact_items.write.format("delta").mode("overwrite").save(str(gold / "fact_order_items"))
        print(f"Gold fact_order_items: {fact_items.count():,} rows")

        fact_payments = (payments.join(orders, F.col("pay.order_id") == F.col("o.order_id"), "left")
                         .select(F.col("pay.order_id"), F.col("o.customer_id"),
                                 F.col("o.order_status"), F.col("o.order_purchase_timestamp"),
                                 F.col("pay.payment_total").cast("decimal(12,2)"),
                                 F.col("pay.payment_count")))
        fact_payments.write.format("delta").mode("overwrite").save(str(gold / "fact_order_payments"))
        print(f"Gold fact_order_payments: {fact_payments.count():,} rows")

        dim_customers = (customers.select("customer_id", "customer_unique_id", "customer_city", "customer_state")
                         .dropDuplicates(["customer_id"]))
        dim_customers.write.format("delta").mode("overwrite").save(str(gold / "dim_customers"))

        dim_products = (products.join(translations, "product_category_name", "left")
                        .select("product_id", "product_category_name", "product_category_name_english",
                                "product_name_lenght", "product_description_lenght", "product_photos_qty",
                                "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm")
                        .dropDuplicates(["product_id"]))
        dim_products.write.format("delta").mode("overwrite").save(str(gold / "dim_products"))
        print("Gold dimensions created: dim_customers, dim_products")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
