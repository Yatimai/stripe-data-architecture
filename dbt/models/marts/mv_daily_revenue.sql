-- models/marts/mv_daily_revenue.sql
-- Pre-aggregated daily revenue by merchant (refreshed hourly by Airflow)

{{ config(materialized='table') }}

SELECT
    f.date_key,
    d.full_date,
    d.year,
    d.month,
    d.month_name,
    m.merchant_key,
    m.business_name,
    m.industry,
    COUNT(*) AS transaction_count,
    COUNT(*) FILTER (WHERE f.is_successful) AS successful_count,
    SUM(f.transaction_amount) AS gross_volume,
    SUM(f.amount_usd) AS gross_volume_usd,
    SUM(f.refund_amount) AS total_refunds,
    SUM(f.fee_amount) AS total_fees,
    SUM(f.net_amount) AS net_revenue,
    AVG(f.transaction_amount) AS avg_transaction,
    COUNT(*) FILTER (WHERE f.is_refunded) AS refund_count,
    COUNT(*) FILTER (WHERE f.is_flagged_fraud) AS fraud_flagged_count,
    ROUND(
        COUNT(*) FILTER (WHERE f.is_refunded)::DECIMAL /
        NULLIF(COUNT(*), 0) * 100, 2
    ) AS refund_rate_pct

FROM {{ ref('fact_transactions') }} f
JOIN {{ ref('dim_date') }} d ON f.date_key = d.date_key
JOIN {{ ref('dim_merchant') }} m ON f.merchant_key = m.merchant_key
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8
