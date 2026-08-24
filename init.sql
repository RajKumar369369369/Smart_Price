CREATE TABLE IF NOT EXISTS current_stock (
    item_id VARCHAR(50),
    store_id VARCHAR(50),
    stock_count INT,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (item_id, store_id)
);

CREATE TABLE IF NOT EXISTS current_price (
    item_id VARCHAR(50),
    store_id VARCHAR(50),
    sell_price DECIMAL(10, 2),
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (item_id, store_id)
);

CREATE TABLE IF NOT EXISTS price_history (
    id SERIAL PRIMARY KEY,
    item_id VARCHAR(50),
    store_id VARCHAR(50),
    sell_price DECIMAL(10, 2),
    predicted_demand DECIMAL(10, 2),
    predicted_profit DECIMAL(10, 2),
    reasoning TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS sales_log (
    id SERIAL PRIMARY KEY,
    item_id VARCHAR(50),
    store_id VARCHAR(50),
    qty INT,
    purchase_timestamp TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS restock_alerts (
    id SERIAL PRIMARY KEY,
    item_id VARCHAR(50),
    store_id VARCHAR(50),
    current_stock INT,
    forecast_7day DECIMAL(10, 2),
    deficit DECIMAL(10, 2),
    status VARCHAR(20) DEFAULT 'pending',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS anomaly_log (
    id SERIAL PRIMARY KEY,
    item_id VARCHAR(50),
    store_id VARCHAR(50),
    actual_sales INT,
    forecasted_sales DECIMAL(10, 2),
    residual DECIMAL(10, 2),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
