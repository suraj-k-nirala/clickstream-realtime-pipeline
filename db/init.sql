-- Bronze Layer: raw events as-is from Kafka
CREATE TABLE IF NOT EXISTS bronze_events (
    id SERIAL PRIMARY KEY,
    user_id VARCHAR(50),
    session_id VARCHAR(50),
    product_id VARCHAR(50),
    event_type VARCHAR(30),
    page_url TEXT,
    event_timestamp BIGINT,
    ingestion_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Silver Layer: cleaned and validated events
CREATE TABLE IF NOT EXISTS silver_events (
    id SERIAL PRIMARY KEY,
    user_id VARCHAR(50),
    session_id VARCHAR(50),
    product_id VARCHAR(50),
    event_type VARCHAR(30),
    page_url TEXT,
    event_time TIMESTAMP,
    processed_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Gold Layer: aggregated business metrics
CREATE TABLE IF NOT EXISTS gold_product_summary (
    product_id VARCHAR(50) PRIMARY KEY,
    total_clicks INT DEFAULT 0,
    purchase_count INT DEFAULT 0,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
