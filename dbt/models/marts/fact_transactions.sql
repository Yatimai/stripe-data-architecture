-- models/marts/fact_transactions.sql
-- Fact table: enriched transaction data for OLAP analytics

{{ config(materialized='incremental', unique_key='transaction_id') }}

SELECT
    t.transaction_id AS transaction_key,
    t.date_key,
    m.merchant_key,
    c.customer_key,
    pm.method_key,
    l.location_key,
    cur.currency_key,

    -- Measures
    t.amount AS transaction_amount,
    t.amount_usd,
    t.refund_amount,
    t.estimated_fee AS fee_amount,
    t.amount_usd - t.refund_amount - t.estimated_fee AS net_amount,
    t.fraud_score,
    NULL::INTEGER AS processing_time_ms,

    -- Degenerate dimensions
    t.status,
    t.device_type,
    t.is_successful,
    t.is_refunded,
    t.is_fraud_flagged AS is_flagged_fraud,

    t.created_at,
    NOW() AS loaded_at

FROM {{ ref('stg_transactions') }} t
LEFT JOIN {{ ref('dim_merchant') }} m
    ON t.merchant_id = m.merchant_id AND m.is_current = TRUE
LEFT JOIN {{ ref('dim_customer') }} c
    ON t.customer_id = c.customer_id AND c.is_current = TRUE
LEFT JOIN analytics.dim_payment_method pm
    ON pm.method_key = 1  -- Simplified join
LEFT JOIN analytics.dim_location l
    ON l.location_key = 1  -- Simplified join
LEFT JOIN analytics.dim_currency cur
    ON t.currency = cur.currency_code

{% if is_incremental() %}
WHERE t.created_at > (SELECT MAX(created_at) FROM {{ this }})
{% endif %}
