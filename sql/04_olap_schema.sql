-- =============================================================================
-- Stripe OLAP Schema - Star Schema
-- Target: Snowflake / DuckDB / PostgreSQL analytics schema
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS analytics;
SET search_path TO analytics;

-- =============================================================================
-- Dimension Tables
-- =============================================================================

CREATE TABLE dim_date (
    date_key        INTEGER PRIMARY KEY,   -- YYYYMMDD format
    full_date       DATE NOT NULL UNIQUE,
    year            SMALLINT NOT NULL,
    quarter         SMALLINT NOT NULL,
    month           SMALLINT NOT NULL,
    month_name      VARCHAR(20) NOT NULL,
    week            SMALLINT NOT NULL,
    day_of_month    SMALLINT NOT NULL,
    day_of_week     SMALLINT NOT NULL,
    day_name        VARCHAR(20) NOT NULL,
    is_weekend      BOOLEAN NOT NULL,
    is_holiday      BOOLEAN DEFAULT FALSE,
    fiscal_year     SMALLINT,
    fiscal_quarter  SMALLINT
);

CREATE TABLE dim_merchant (
    merchant_key    SERIAL PRIMARY KEY,
    merchant_id     UUID NOT NULL,
    business_name   VARCHAR(300) NOT NULL,
    industry        VARCHAR(100) NOT NULL,
    country         VARCHAR(100),
    region          VARCHAR(50),
    mcc_code        CHAR(4),
    risk_level      VARCHAR(20),
    -- SCD Type 2
    effective_from  DATE NOT NULL DEFAULT CURRENT_DATE,
    effective_to    DATE DEFAULT '9999-12-31',
    is_current      BOOLEAN DEFAULT TRUE
);

CREATE TABLE dim_customer (
    customer_key    SERIAL PRIMARY KEY,
    customer_id     UUID NOT NULL,
    name            VARCHAR(200),
    country         VARCHAR(100),
    region          VARCHAR(50),
    segment         VARCHAR(50),        -- VIP, regular, new, churned
    lifetime_value  DECIMAL(15,2),
    first_txn_date  DATE,
    total_txn_count INTEGER DEFAULT 0,
    -- SCD Type 2
    effective_from  DATE NOT NULL DEFAULT CURRENT_DATE,
    effective_to    DATE DEFAULT '9999-12-31',
    is_current      BOOLEAN DEFAULT TRUE
);

CREATE TABLE dim_payment_method (
    method_key      SERIAL PRIMARY KEY,
    type            VARCHAR(30) NOT NULL,
    provider        VARCHAR(50),
    is_digital      BOOLEAN DEFAULT FALSE
);

CREATE TABLE dim_location (
    location_key    SERIAL PRIMARY KEY,
    country_code    CHAR(2),
    country_name    VARCHAR(100),
    region          VARCHAR(50),
    timezone        VARCHAR(50)
);

CREATE TABLE dim_currency (
    currency_key    SERIAL PRIMARY KEY,
    currency_code   CHAR(3) NOT NULL UNIQUE,
    currency_name   VARCHAR(50),
    symbol          VARCHAR(5)
);

-- =============================================================================
-- Fact Table
-- =============================================================================

CREATE TABLE fact_transactions (
    transaction_key     UUID PRIMARY KEY,
    date_key            INTEGER NOT NULL REFERENCES dim_date(date_key),
    merchant_key        INTEGER NOT NULL REFERENCES dim_merchant(merchant_key),
    customer_key        INTEGER NOT NULL REFERENCES dim_customer(customer_key),
    method_key          INTEGER NOT NULL REFERENCES dim_payment_method(method_key),
    location_key        INTEGER REFERENCES dim_location(location_key),
    currency_key        INTEGER REFERENCES dim_currency(currency_key),
    -- Measures
    transaction_amount  DECIMAL(15,2) NOT NULL,
    amount_usd          DECIMAL(15,2),
    refund_amount       DECIMAL(15,2) DEFAULT 0,
    fee_amount          DECIMAL(15,2) DEFAULT 0,
    net_amount          DECIMAL(15,2),
    fraud_score         DECIMAL(5,4),
    processing_time_ms  INTEGER,
    -- Degenerate dimensions
    status              VARCHAR(20) NOT NULL,
    device_type         VARCHAR(20),
    is_successful       BOOLEAN NOT NULL,
    is_refunded         BOOLEAN DEFAULT FALSE,
    is_flagged_fraud    BOOLEAN DEFAULT FALSE,
    -- Timestamps
    created_at          TIMESTAMP NOT NULL,
    loaded_at           TIMESTAMP DEFAULT NOW()
);

-- =============================================================================
-- Materialized Views (Pre-Aggregations)
-- =============================================================================

-- Daily revenue by merchant
CREATE MATERIALIZED VIEW mv_daily_revenue AS
SELECT
    f.date_key,
    d.full_date,
    d.year,
    d.month,
    d.month_name,
    m.merchant_key,
    m.business_name,
    m.industry,
    c.currency_code,
    COUNT(*) AS transaction_count,
    COUNT(*) FILTER (WHERE f.is_successful) AS successful_count,
    SUM(f.transaction_amount) AS gross_volume,
    SUM(f.amount_usd) AS gross_volume_usd,
    SUM(f.refund_amount) AS total_refunds,
    SUM(f.fee_amount) AS total_fees,
    SUM(f.net_amount) AS net_revenue,
    AVG(f.transaction_amount) AS avg_transaction,
    COUNT(*) FILTER (WHERE f.is_refunded) AS refund_count,
    COUNT(*) FILTER (WHERE f.is_flagged_fraud) AS fraud_flagged_count
FROM fact_transactions f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_merchant m ON f.merchant_key = m.merchant_key
JOIN dim_currency c ON f.currency_key = c.currency_key
GROUP BY f.date_key, d.full_date, d.year, d.month, d.month_name,
         m.merchant_key, m.business_name, m.industry, c.currency_code;

-- Monthly merchant KPIs
CREATE MATERIALIZED VIEW mv_monthly_merchant_kpi AS
SELECT
    d.year,
    d.month,
    m.merchant_key,
    m.business_name,
    m.industry,
    m.risk_level,
    COUNT(*) AS total_transactions,
    SUM(f.amount_usd) AS gmv_usd,
    AVG(f.amount_usd) AS avg_txn_usd,
    SUM(f.refund_amount) AS total_refunds_usd,
    ROUND(
        SUM(f.refund_amount) / NULLIF(SUM(f.amount_usd), 0) * 100, 2
    ) AS refund_rate_pct,
    COUNT(DISTINCT f.customer_key) AS unique_customers,
    COUNT(*) FILTER (WHERE f.is_flagged_fraud) AS fraud_flags,
    AVG(f.fraud_score) AS avg_fraud_score,
    AVG(f.processing_time_ms) AS avg_processing_ms
FROM fact_transactions f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_merchant m ON f.merchant_key = m.merchant_key
WHERE m.is_current = TRUE
GROUP BY d.year, d.month, m.merchant_key, m.business_name,
         m.industry, m.risk_level;

-- Fraud summary by segment
CREATE MATERIALIZED VIEW mv_fraud_summary AS
SELECT
    d.year,
    d.month,
    cust.segment,
    l.country_name,
    pm.type AS payment_type,
    COUNT(*) AS total_transactions,
    COUNT(*) FILTER (WHERE f.is_flagged_fraud) AS flagged_count,
    ROUND(
        COUNT(*) FILTER (WHERE f.is_flagged_fraud)::DECIMAL /
        NULLIF(COUNT(*), 0) * 100, 4
    ) AS fraud_rate_pct,
    AVG(f.fraud_score) AS avg_fraud_score,
    MAX(f.fraud_score) AS max_fraud_score,
    SUM(f.amount_usd) FILTER (WHERE f.is_flagged_fraud) AS flagged_volume_usd
FROM fact_transactions f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_customer cust ON f.customer_key = cust.customer_key
JOIN dim_location l ON f.location_key = l.location_key
JOIN dim_payment_method pm ON f.method_key = pm.method_key
WHERE cust.is_current = TRUE
GROUP BY d.year, d.month, cust.segment, l.country_name, pm.type;

-- =============================================================================
-- Indexes for OLAP queries
-- =============================================================================

CREATE INDEX idx_fact_date ON fact_transactions (date_key);
CREATE INDEX idx_fact_merchant ON fact_transactions (merchant_key);
CREATE INDEX idx_fact_customer ON fact_transactions (customer_key);
CREATE INDEX idx_fact_fraud ON fact_transactions (fraud_score DESC)
    WHERE is_flagged_fraud = TRUE;

-- Refresh indexes on materialized views
CREATE UNIQUE INDEX idx_mv_daily_rev ON mv_daily_revenue (date_key, merchant_key, currency_code);
CREATE INDEX idx_mv_monthly_kpi ON mv_monthly_merchant_kpi (year, month, merchant_key);
