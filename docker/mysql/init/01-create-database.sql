
CREATE DATABASE IF NOT EXISTS ecommerce
CHARACTER SET utf8mb4
COLLATE utf8mb4_0900_ai_ci;

USE ecommerce;

CREATE TABLE IF NOT EXISTS customers (
    customer_id CHAR(32) NOT NULL,
    customer_unique_id CHAR(32) NOT NULL,
    customer_zip_code_prefix CHAR(5),
    customer_city VARCHAR(120),
    customer_state CHAR(2),
    PRIMARY KEY (customer_id),
    INDEX idx_customer_unique (customer_unique_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS orders (
    order_id CHAR(32) NOT NULL,
    customer_id CHAR(32) NOT NULL,
    order_status VARCHAR(30) NOT NULL,
    order_purchase_timestamp DATETIME(6),
    order_approved_at DATETIME(6),
    order_delivered_carrier_date DATETIME(6),
    order_delivered_customer_date DATETIME(6),
    order_estimated_delivery_date DATETIME(6),
    PRIMARY KEY (order_id),
    INDEX idx_orders_customer (customer_id),
    INDEX idx_orders_purchase (order_purchase_timestamp)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS order_items (
    order_id CHAR(32) NOT NULL,
    order_item_id INT NOT NULL,
    product_id CHAR(32) NOT NULL,
    seller_id CHAR(32) NOT NULL,
    shipping_limit_date DATETIME(6),
    price DECIMAL(12,2),
    freight_value DECIMAL(12,2),
    PRIMARY KEY (order_id, order_item_id),
    INDEX idx_items_product (product_id),
    INDEX idx_items_seller (seller_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS payments (
    order_id CHAR(32) NOT NULL,
    payment_sequential INT NOT NULL,
    payment_type VARCHAR(40),
    payment_installments INT,
    payment_value DECIMAL(12,2),
    PRIMARY KEY (order_id, payment_sequential),
    INDEX idx_payments_order (order_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS reviews (
    review_id CHAR(32) NOT NULL,
    order_id CHAR(32) NOT NULL,
    review_score TINYINT UNSIGNED,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date DATETIME(6),
    review_answer_timestamp DATETIME(6),
    PRIMARY KEY (review_id),
    INDEX idx_reviews_order (order_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS products (
    product_id CHAR(32) NOT NULL,
    product_category_name VARCHAR(120),
    product_name_lenght INT,
    product_description_lenght INT,
    product_photos_qty INT,
    product_weight_g INT,
    product_length_cm INT,
    product_height_cm INT,
    product_width_cm INT,
    PRIMARY KEY (product_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS sellers (
    seller_id CHAR(32) NOT NULL,
    seller_zip_code_prefix CHAR(5),
    seller_city VARCHAR(120),
    seller_state CHAR(2),
    PRIMARY KEY (seller_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS product_category_translation (
    product_category_name VARCHAR(120) NOT NULL,
    product_category_name_english VARCHAR(120),
    PRIMARY KEY (product_category_name)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS geolocation (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    geolocation_zip_code_prefix CHAR(5),
    geolocation_lat DECIMAL(10,8),
    geolocation_lng DECIMAL(11,8),
    geolocation_city VARCHAR(120),
    geolocation_state CHAR(2),
    row_hash CHAR(64) NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uq_geolocation_row_hash (row_hash),
    INDEX idx_geo_zip (geolocation_zip_code_prefix)
) ENGINE=InnoDB;
