-- models/marts/dim_merchant.sql
-- SCD Type 2 dimension for merchants

SELECT
    ROW_NUMBER() OVER (ORDER BY m.merchant_id) AS merchant_key,
    m.merchant_id,
    m.business_name,
    m.industry,
    c.country_name AS country,
    c.region,
    m.mcc_code,
    m.risk_level,
    CURRENT_DATE AS effective_from,
    '9999-12-31'::DATE AS effective_to,
    TRUE AS is_current
FROM {{ source('stripe_oltp', 'merchants') }} m
LEFT JOIN {{ source('stripe_oltp', 'countries') }} c
    ON m.country_code = c.country_code
WHERE m.is_active = TRUE
