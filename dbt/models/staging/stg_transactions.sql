-- models/staging/stg_transactions.sql
-- Staging layer: clean and standardize raw OLTP transaction data

WITH source AS (
    SELECT
        t.transaction_id,
        t.merchant_id,
        t.customer_id,
        t.payment_method_id,
        t.amount,
        t.currency,
        t.amount_usd,
        t.status,
        t.device_type,
        t.ip_address,
        t.created_at,
        t.updated_at,
        -- Join fraud indicators
        fi.anomaly_score,
        fi.risk_level AS fraud_risk_level,
        fi.is_flagged AS is_fraud_flagged,
        fi.rules_triggered,
        -- Join refunds
        r.refund_id,
        r.amount AS refund_amount,
        r.reason AS refund_reason,
        r.status AS refund_status
    FROM {{ source('stripe_oltp', 'transactions') }} t
    LEFT JOIN {{ source('stripe_oltp', 'fraud_indicators') }} fi
        ON t.transaction_id = fi.transaction_id
        AND t.created_at = fi.transaction_date
    LEFT JOIN {{ source('stripe_oltp', 'refunds') }} r
        ON t.transaction_id = r.transaction_id
        AND t.created_at = r.transaction_date
)

SELECT
    transaction_id,
    merchant_id,
    customer_id,
    payment_method_id,
    amount,
    currency,
    COALESCE(amount_usd, amount) AS amount_usd,
    status,
    device_type,
    ip_address,
    created_at,
    updated_at,

    -- Derived fields
    CAST(TO_CHAR(created_at, 'YYYYMMDD') AS INTEGER) AS date_key,
    EXTRACT(HOUR FROM created_at) AS transaction_hour,

    -- Fraud fields
    COALESCE(anomaly_score, 0) AS fraud_score,
    fraud_risk_level,
    COALESCE(is_fraud_flagged, FALSE) AS is_fraud_flagged,
    rules_triggered,

    -- Refund fields
    refund_id IS NOT NULL AS has_refund,
    COALESCE(refund_amount, 0) AS refund_amount,
    refund_reason,

    -- Fee calculation (Stripe fee model: 2.9% + $0.30)
    ROUND(amount * 0.029 + 0.30, 2) AS estimated_fee,

    -- Status flags
    status = 'successful' AS is_successful,
    status = 'refunded' AS is_refunded,
    status = 'failed' AS is_failed

FROM source
WHERE created_at >= '{{ var("start_date") }}'
