-- models/staging/stg_merchants.sql
-- Staging layer: clean and standardize merchant data

SELECT
    m.merchant_id,
    m.business_name,
    m.legal_name,
    m.industry,
    m.country_code,
    c.country_name,
    c.region,
    m.mcc_code,
    m.risk_level,
    m.created_at,
    m.updated_at,
    m.is_active
FROM {{ source('stripe_oltp', 'merchants') }} m
LEFT JOIN {{ source('stripe_oltp', 'countries') }} c
    ON m.country_code = c.country_code
WHERE m.is_active = TRUE
