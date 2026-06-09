-- =============================================================================
-- Stripe OLTP - Indexes & Performance Optimization
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Transactions indexes (most queried table)
-- ---------------------------------------------------------------------------

-- Composite: merchant lookups with date range
CREATE INDEX idx_txn_merchant_date
    ON transactions (merchant_id, created_at DESC);

-- Unique idempotency key (must include partition column)
CREATE UNIQUE INDEX idx_txn_idempotency
    ON transactions (idempotency_key, created_at)
    WHERE idempotency_key IS NOT NULL;

-- Composite: customer lookups with status filter
CREATE INDEX idx_txn_customer_status
    ON transactions (customer_id, status, created_at DESC);

-- Partial index: only pending/processing transactions (hot queries)
CREATE INDEX idx_txn_pending
    ON transactions (status, created_at)
    WHERE status IN ('pending', 'processing');

-- Currency analysis
CREATE INDEX idx_txn_currency_date
    ON transactions (currency, created_at DESC);

-- Fraud investigation: IP-based lookups
CREATE INDEX idx_txn_ip_address
    ON transactions (ip_address)
    WHERE ip_address IS NOT NULL;

-- JSONB metadata queries
CREATE INDEX idx_txn_metadata
    ON transactions USING GIN (metadata);

-- ---------------------------------------------------------------------------
-- Fraud indicators indexes
-- ---------------------------------------------------------------------------

-- High-risk flagged transactions (hot query)
CREATE INDEX idx_fraud_flagged
    ON fraud_indicators (is_flagged, anomaly_score DESC)
    WHERE is_flagged = TRUE;

-- Unreviewed flagged items
CREATE INDEX idx_fraud_unreviewed
    ON fraud_indicators (created_at DESC)
    WHERE is_flagged = TRUE AND reviewed_at IS NULL;

-- Model version analysis
CREATE INDEX idx_fraud_model_version
    ON fraud_indicators (model_version, created_at DESC);

-- ---------------------------------------------------------------------------
-- Refunds indexes
-- ---------------------------------------------------------------------------

CREATE INDEX idx_refunds_txn
    ON refunds (transaction_id);

CREATE INDEX idx_refunds_status_date
    ON refunds (status, created_at DESC);

CREATE INDEX idx_refunds_reason
    ON refunds (reason, created_at DESC);

-- ---------------------------------------------------------------------------
-- Customer & Merchant indexes
-- ---------------------------------------------------------------------------

CREATE INDEX idx_customers_country
    ON customers (country_code)
    WHERE is_active = TRUE;

CREATE INDEX idx_customers_created
    ON customers (created_at DESC);

CREATE INDEX idx_merchants_industry
    ON merchants (industry, country_code)
    WHERE is_active = TRUE;

CREATE INDEX idx_merchants_risk
    ON merchants (risk_level)
    WHERE risk_level IN ('elevated', 'high');

-- ---------------------------------------------------------------------------
-- Payment methods
-- ---------------------------------------------------------------------------

CREATE INDEX idx_pm_customer
    ON payment_methods (customer_id)
    WHERE is_active = TRUE;

-- ---------------------------------------------------------------------------
-- Audit log (time-series queries)
-- ---------------------------------------------------------------------------

CREATE INDEX idx_audit_table_date
    ON audit_log (table_name, performed_at DESC);

CREATE INDEX idx_audit_user
    ON audit_log (performed_by, performed_at DESC);

-- ---------------------------------------------------------------------------
-- Statistics refresh for query planner
-- ---------------------------------------------------------------------------

ANALYZE transactions;
ANALYZE customers;
ANALYZE merchants;
ANALYZE refunds;
ANALYZE fraud_indicators;
