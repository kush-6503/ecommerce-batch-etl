CREATE SCHEMA IF NOT EXISTS analytics;
CREATE TABLE IF NOT EXISTS analytics.dim_product (
    product_key BIGSERIAL PRIMARY KEY,
    product_id TEXT UNIQUE NOT NULL,
    category TEXT, subcategory TEXT, brand TEXT
);
CREATE TABLE IF NOT EXISTS analytics.dim_seller (
    seller_key BIGSERIAL PRIMARY KEY,
    seller_id TEXT UNIQUE NOT NULL,
    seller_rating NUMERIC(4,2)
);
CREATE TABLE IF NOT EXISTS analytics.dim_location (
    location_key BIGSERIAL PRIMARY KEY,
    location TEXT UNIQUE NOT NULL
);
CREATE TABLE IF NOT EXISTS analytics.fact_order (
    order_key BIGSERIAL PRIMARY KEY,
    order_natural_key TEXT UNIQUE NOT NULL,
    user_id TEXT, product_id TEXT, seller_id TEXT, location TEXT,
    purchase_date DATE NOT NULL,
    price NUMERIC(14,2), discount NUMERIC(8,2), final_price NUMERIC(14,2),
    shipping_time_days INTEGER, is_returned BOOLEAN, delivery_status TEXT,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS analytics.daily_delivery_metrics (
    metric_date DATE PRIMARY KEY,
    total_orders BIGINT NOT NULL,
    delivered_orders BIGINT NOT NULL,
    delayed_orders BIGINT NOT NULL,
    returned_orders BIGINT NOT NULL,
    avg_shipping_days NUMERIC(10,2),
    gross_revenue NUMERIC(18,2),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
