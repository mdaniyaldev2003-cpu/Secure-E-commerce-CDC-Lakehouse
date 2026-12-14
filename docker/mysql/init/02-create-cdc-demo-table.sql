USE ecommerce;

-- Synthetic-only CDC test table. Do not place real customer PII here.
CREATE TABLE IF NOT EXISTS cdc_demo_events (
    event_id CHAR(36) NOT NULL,
    customer_ref CHAR(32) NOT NULL,
    full_name VARCHAR(120),
    email VARCHAR(255),
    phone VARCHAR(40),
    national_id VARCHAR(32),
    event_note VARCHAR(255),
    created_at DATETIME(6) NOT NULL,
    updated_at DATETIME(6) NOT NULL,
    PRIMARY KEY (event_id),
    INDEX idx_cdc_demo_customer_ref (customer_ref)
) ENGINE=InnoDB;
