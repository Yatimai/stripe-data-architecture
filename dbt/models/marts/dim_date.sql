-- models/marts/dim_date.sql
-- Date dimension with fiscal calendar support

{{ config(materialized='table') }}

WITH date_spine AS (
    SELECT
        generate_series(
            '2024-01-01'::DATE,
            '2026-12-31'::DATE,
            '1 day'::INTERVAL
        )::DATE AS full_date
)

SELECT
    CAST(TO_CHAR(full_date, 'YYYYMMDD') AS INTEGER) AS date_key,
    full_date,
    EXTRACT(YEAR FROM full_date)::SMALLINT AS year,
    EXTRACT(QUARTER FROM full_date)::SMALLINT AS quarter,
    EXTRACT(MONTH FROM full_date)::SMALLINT AS month,
    TO_CHAR(full_date, 'Month') AS month_name,
    EXTRACT(WEEK FROM full_date)::SMALLINT AS week,
    EXTRACT(DAY FROM full_date)::SMALLINT AS day_of_month,
    EXTRACT(DOW FROM full_date)::SMALLINT AS day_of_week,
    TO_CHAR(full_date, 'Day') AS day_name,
    EXTRACT(DOW FROM full_date) IN (0, 6) AS is_weekend,
    FALSE AS is_holiday,
    -- Fiscal year (starts February for Stripe)
    CASE WHEN EXTRACT(MONTH FROM full_date) >= 2
         THEN EXTRACT(YEAR FROM full_date)::SMALLINT
         ELSE (EXTRACT(YEAR FROM full_date) - 1)::SMALLINT
    END AS fiscal_year,
    CASE WHEN EXTRACT(MONTH FROM full_date) >= 2
         THEN ((EXTRACT(MONTH FROM full_date) - 2) / 3 + 1)::SMALLINT
         ELSE 4::SMALLINT
    END AS fiscal_quarter
FROM date_spine
