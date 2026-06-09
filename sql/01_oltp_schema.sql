-- =============================================================================
-- Stripe OLTP Schema - PostgreSQL 16
-- Normalized 3NF with ACID compliance
-- =============================================================================

-- Create databases
CREATE DATABASE airflow_db;

-- Extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_stat_statements";
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- =============================================================================
-- Reference Tables (slowly changing dimensions)
-- =============================================================================

CREATE TABLE countries (
    country_code    CHAR(2) PRIMARY KEY,
    country_name    VARCHAR(100) NOT NULL,
    region          VARCHAR(50) NOT NULL,
    currency_code   CHAR(3) NOT NULL,
    timezone        VARCHAR(50) NOT NULL,
    updated_at      TIMESTAMP DEFAULT NOW()
);

CREATE TABLE currencies (
    currency_code   CHAR(3) PRIMARY KEY,
    currency_name   VARCHAR(50) NOT NULL,
    symbol          VARCHAR(5),
    exchange_rate_usd DECIMAL(12,6) NOT NULL DEFAULT 1.000000,
    last_updated    TIMESTAMP DEFAULT NOW()
);

-- =============================================================================
-- Core Entities
-- =============================================================================

CREATE TABLE customers (
    customer_id     UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    email           VARCHAR(255) NOT NULL UNIQUE,
    name            VARCHAR(200) NOT NULL,
    phone           VARCHAR(20),
    country_code    CHAR(2) REFERENCES countries(country_code),
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    is_active       BOOLEAN DEFAULT TRUE,
    -- GDPR: soft delete support
    deleted_at      TIMESTAMP
);

CREATE TABLE merchants (
    merchant_id     UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    business_name   VARCHAR(300) NOT NULL,
    legal_name      VARCHAR(300),
    industry        VARCHAR(100) NOT NULL,
    country_code    CHAR(2) REFERENCES countries(country_code),
    mcc_code        CHAR(4),          -- Merchant Category Code
    risk_level      VARCHAR(20) DEFAULT 'standard'
                    CHECK (risk_level IN ('low', 'standard', 'elevated', 'high')),
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    is_active       BOOLEAN DEFAULT TRUE
);

CREATE TABLE payment_methods (
    payment_method_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    customer_id     UUID NOT NULL REFERENCES customers(customer_id),
    type            VARCHAR(30) NOT NULL
                    CHECK (type IN ('card', 'bank_transfer', 'digital_wallet', 'crypto')),
    provider        VARCHAR(50),       -- visa, mastercard, apple_pay, etc.
    last_four       CHAR(4),
    expiry_month    SMALLINT CHECK (expiry_month BETWEEN 1 AND 12),
    expiry_year     SMALLINT,
    -- PCI-DSS: Token instead of PAN
    token           VARCHAR(255) NOT NULL,
    is_default      BOOLEAN DEFAULT FALSE,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    is_active       BOOLEAN DEFAULT TRUE
);

-- =============================================================================
-- Transactional Tables (High Volume)
-- =============================================================================

-- Partitioned by month for performance
CREATE TABLE transactions (
    transaction_id  UUID NOT NULL DEFAULT uuid_generate_v4(),
    merchant_id     UUID NOT NULL REFERENCES merchants(merchant_id),
    customer_id     UUID NOT NULL REFERENCES customers(customer_id),
    payment_method_id UUID NOT NULL REFERENCES payment_methods(payment_method_id),
    amount          DECIMAL(15,2) NOT NULL CHECK (amount > 0),
    currency        CHAR(3) NOT NULL REFERENCES currencies(currency_code),
    amount_usd      DECIMAL(15,2),     -- Normalized to USD
    status          VARCHAR(20) NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'processing', 'successful',
                                      'failed', 'cancelled', 'refunded')),
    device_type     VARCHAR(20)
                    CHECK (device_type IN ('desktop', 'mobile', 'tablet', 'api', 'pos')),
    ip_address      INET,
    user_agent      TEXT,
    idempotency_key VARCHAR(255),
    metadata        JSONB,            -- Flexible additional data
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (transaction_id, created_at)
) PARTITION BY RANGE (created_at);

-- Create monthly partitions (2025)
CREATE TABLE transactions_2025_01 PARTITION OF transactions
    FOR VALUES FROM ('2025-01-01') TO ('2025-02-01');
CREATE TABLE transactions_2025_02 PARTITION OF transactions
    FOR VALUES FROM ('2025-02-01') TO ('2025-03-01');
CREATE TABLE transactions_2025_03 PARTITION OF transactions
    FOR VALUES FROM ('2025-03-01') TO ('2025-04-01');
CREATE TABLE transactions_2025_04 PARTITION OF transactions
    FOR VALUES FROM ('2025-04-01') TO ('2025-05-01');
CREATE TABLE transactions_2025_05 PARTITION OF transactions
    FOR VALUES FROM ('2025-05-01') TO ('2025-06-01');
CREATE TABLE transactions_2025_06 PARTITION OF transactions
    FOR VALUES FROM ('2025-06-01') TO ('2025-07-01');
CREATE TABLE transactions_2025_07 PARTITION OF transactions
    FOR VALUES FROM ('2025-07-01') TO ('2025-08-01');
CREATE TABLE transactions_2025_08 PARTITION OF transactions
    FOR VALUES FROM ('2025-08-01') TO ('2025-09-01');
CREATE TABLE transactions_2025_09 PARTITION OF transactions
    FOR VALUES FROM ('2025-09-01') TO ('2025-10-01');
CREATE TABLE transactions_2025_10 PARTITION OF transactions
    FOR VALUES FROM ('2025-10-01') TO ('2025-11-01');
CREATE TABLE transactions_2025_11 PARTITION OF transactions
    FOR VALUES FROM ('2025-11-01') TO ('2025-12-01');
CREATE TABLE transactions_2025_12 PARTITION OF transactions
    FOR VALUES FROM ('2025-12-01') TO ('2026-01-01');
-- 2026
CREATE TABLE transactions_2026_01 PARTITION OF transactions
    FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE transactions_2026_02 PARTITION OF transactions
    FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');

CREATE TABLE refunds (
    refund_id       UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    transaction_id  UUID NOT NULL,
    transaction_date TIMESTAMP NOT NULL,  -- Needed for partition routing
    amount          DECIMAL(15,2) NOT NULL CHECK (amount > 0),
    currency        CHAR(3) NOT NULL REFERENCES currencies(currency_code),
    reason          VARCHAR(100) NOT NULL
                    CHECK (reason IN ('customer_request', 'duplicate',
                                      'fraudulent', 'product_issue', 'other')),
    status          VARCHAR(20) NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'processing', 'completed', 'failed')),
    initiated_by    VARCHAR(20) DEFAULT 'customer'
                    CHECK (initiated_by IN ('customer', 'merchant', 'system', 'admin')),
    notes           TEXT,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMP,
    FOREIGN KEY (transaction_id, transaction_date) REFERENCES transactions(transaction_id, created_at)
);

CREATE TABLE fraud_indicators (
    indicator_id    UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    transaction_id  UUID NOT NULL,
    transaction_date TIMESTAMP NOT NULL,
    anomaly_score   DECIMAL(5,4) NOT NULL CHECK (anomaly_score BETWEEN 0 AND 1),
    risk_level      VARCHAR(20) NOT NULL
                    CHECK (risk_level IN ('low', 'medium', 'high', 'critical')),
    rules_triggered TEXT[],           -- Array of rule names
    is_flagged      BOOLEAN NOT NULL DEFAULT FALSE,
    is_confirmed_fraud BOOLEAN,
    model_version   VARCHAR(20),
    reviewed_by     VARCHAR(100),
    reviewed_at     TIMESTAMP,
    created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
    FOREIGN KEY (transaction_id, transaction_date) REFERENCES transactions(transaction_id, created_at)
);

-- =============================================================================
-- Audit Table (Security & Compliance)
-- =============================================================================

CREATE TABLE audit_log (
    log_id          BIGSERIAL PRIMARY KEY,
    table_name      VARCHAR(50) NOT NULL,
    operation       VARCHAR(10) NOT NULL CHECK (operation IN ('INSERT', 'UPDATE', 'DELETE')),
    record_id       UUID,
    old_values      JSONB,
    new_values      JSONB,
    performed_by    VARCHAR(100) NOT NULL DEFAULT current_user,
    performed_at    TIMESTAMP NOT NULL DEFAULT NOW(),
    ip_address      INET
);

-- =============================================================================
-- RBAC Roles
-- =============================================================================

-- Read-only role for analytics
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'data_reader') THEN
        CREATE ROLE data_reader;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'data_writer') THEN
        CREATE ROLE data_writer;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'auditor') THEN
        CREATE ROLE auditor;
    END IF;
END $$;

GRANT SELECT ON ALL TABLES IN SCHEMA public TO data_reader;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO data_writer;
GRANT SELECT ON audit_log TO auditor;

-- =============================================================================
-- Audit Trigger Function
-- =============================================================================

CREATE OR REPLACE FUNCTION fn_audit_trigger()
RETURNS TRIGGER AS $$
DECLARE
    rec_id UUID;
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF TG_TABLE_NAME = 'refunds' THEN
            rec_id := OLD.refund_id;
        ELSE
            rec_id := OLD.transaction_id;
        END IF;
        INSERT INTO audit_log (table_name, operation, record_id, old_values)
        VALUES (TG_TABLE_NAME, 'DELETE', rec_id, to_jsonb(OLD));
    ELSIF TG_OP = 'UPDATE' THEN
        IF TG_TABLE_NAME = 'refunds' THEN
            rec_id := NEW.refund_id;
        ELSE
            rec_id := NEW.transaction_id;
        END IF;
        INSERT INTO audit_log (table_name, operation, record_id, old_values, new_values)
        VALUES (TG_TABLE_NAME, 'UPDATE', rec_id, to_jsonb(OLD), to_jsonb(NEW));
    ELSIF TG_OP = 'INSERT' THEN
        IF TG_TABLE_NAME = 'refunds' THEN
            rec_id := NEW.refund_id;
        ELSE
            rec_id := NEW.transaction_id;
        END IF;
        INSERT INTO audit_log (table_name, operation, record_id, new_values)
        VALUES (TG_TABLE_NAME, 'INSERT', rec_id, to_jsonb(NEW));
    END IF;
    RETURN COALESCE(NEW, OLD);
END;
$$ LANGUAGE plpgsql;

-- Apply audit triggers
CREATE TRIGGER trg_transactions_audit
    AFTER INSERT OR UPDATE OR DELETE ON transactions
    FOR EACH ROW EXECUTE FUNCTION fn_audit_trigger();

CREATE TRIGGER trg_refunds_audit
    AFTER INSERT OR UPDATE OR DELETE ON refunds
    FOR EACH ROW EXECUTE FUNCTION fn_audit_trigger();

-- =============================================================================
-- Logical Replication Publication (for Debezium CDC)
-- =============================================================================

CREATE PUBLICATION stripe_cdc_publication
    FOR TABLE transactions, refunds, fraud_indicators, customers, merchants;

ALTER PUBLICATION stripe_cdc_publication SET (publish_via_partition_root = true);
