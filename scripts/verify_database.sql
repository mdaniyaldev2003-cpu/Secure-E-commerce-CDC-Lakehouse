USE ecommerce;

SELECT 'customers' AS table_name, COUNT(*) AS total_rows FROM customers
UNION ALL SELECT 'sellers', COUNT(*) FROM sellers
UNION ALL SELECT 'products', COUNT(*) FROM products
UNION ALL SELECT 'product_category_translation', COUNT(*) FROM product_category_translation
UNION ALL SELECT 'orders', COUNT(*) FROM orders
UNION ALL SELECT 'order_items', COUNT(*) FROM order_items
UNION ALL SELECT 'payments', COUNT(*) FROM payments
UNION ALL SELECT 'reviews', COUNT(*) FROM reviews
UNION ALL SELECT 'geolocation', COUNT(*) FROM geolocation;

SELECT
  (SELECT COUNT(*) FROM orders o LEFT JOIN customers c ON o.customer_id=c.customer_id WHERE c.customer_id IS NULL) AS orders_without_customers,
  (SELECT COUNT(*) FROM order_items i LEFT JOIN orders o ON i.order_id=o.order_id WHERE o.order_id IS NULL) AS items_without_orders,
  (SELECT COUNT(*) FROM order_items i LEFT JOIN products p ON i.product_id=p.product_id WHERE p.product_id IS NULL) AS items_without_products,
  (SELECT COUNT(*) FROM order_items i LEFT JOIN sellers s ON i.seller_id=s.seller_id WHERE s.seller_id IS NULL) AS items_without_sellers,
  (SELECT COUNT(*) FROM payments p LEFT JOIN orders o ON p.order_id=o.order_id WHERE o.order_id IS NULL) AS orphan_payments,
  (SELECT COUNT(*) FROM reviews r LEFT JOIN orders o ON r.order_id=o.order_id WHERE o.order_id IS NULL) AS orphan_reviews,
  (SELECT COUNT(*) - COUNT(DISTINCT row_hash) FROM geolocation) AS duplicate_geo_hashes;
