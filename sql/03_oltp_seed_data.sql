-- =============================================================================
-- Stripe OLTP - Test Seed Data
-- =============================================================================

-- Reference data
INSERT INTO currencies (currency_code, currency_name, symbol, exchange_rate_usd) VALUES
    ('USD', 'US Dollar', '$', 1.000000),
    ('EUR', 'Euro', '€', 1.085000),
    ('GBP', 'British Pound', '£', 1.270000),
    ('JPY', 'Japanese Yen', '¥', 0.006700),
    ('CAD', 'Canadian Dollar', 'C$', 0.740000),
    ('CHF', 'Swiss Franc', 'CHF', 1.120000),
    ('AUD', 'Australian Dollar', 'A$', 0.650000);

INSERT INTO countries (country_code, country_name, region, currency_code, timezone) VALUES
    ('US', 'United States', 'North America', 'USD', 'America/New_York'),
    ('FR', 'France', 'Europe', 'EUR', 'Europe/Paris'),
    ('GB', 'United Kingdom', 'Europe', 'GBP', 'Europe/London'),
    ('DE', 'Germany', 'Europe', 'EUR', 'Europe/Berlin'),
    ('JP', 'Japan', 'Asia Pacific', 'JPY', 'Asia/Tokyo'),
    ('CA', 'Canada', 'North America', 'CAD', 'America/Toronto'),
    ('AU', 'Australia', 'Asia Pacific', 'AUD', 'Australia/Sydney'),
    ('CH', 'Switzerland', 'Europe', 'CHF', 'Europe/Zurich');

-- Customers
INSERT INTO customers (customer_id, email, name, country_code) VALUES
    ('a1000000-0000-0000-0000-000000000001', 'alice.martin@example.com', 'Alice Martin', 'FR'),
    ('a1000000-0000-0000-0000-000000000002', 'bob.smith@example.com', 'Bob Smith', 'US'),
    ('a1000000-0000-0000-0000-000000000003', 'carla.rossi@example.com', 'Carla Rossi', 'GB'),
    ('a1000000-0000-0000-0000-000000000004', 'david.mueller@example.com', 'David Mueller', 'DE'),
    ('a1000000-0000-0000-0000-000000000005', 'emily.tanaka@example.com', 'Emily Tanaka', 'JP'),
    ('a1000000-0000-0000-0000-000000000006', 'frank.dupont@example.com', 'Frank Dupont', 'FR'),
    ('a1000000-0000-0000-0000-000000000007', 'grace.wilson@example.com', 'Grace Wilson', 'CA'),
    ('a1000000-0000-0000-0000-000000000008', 'henry.chen@example.com', 'Henry Chen', 'AU');

-- Merchants
INSERT INTO merchants (merchant_id, business_name, industry, country_code, mcc_code, risk_level) VALUES
    ('b2000000-0000-0000-0000-000000000001', 'TechCorp SaaS', 'technology', 'US', '5734', 'low'),
    ('b2000000-0000-0000-0000-000000000002', 'FashionHub EU', 'retail', 'FR', '5691', 'standard'),
    ('b2000000-0000-0000-0000-000000000003', 'GlobalFood Delivery', 'food_delivery', 'GB', '5812', 'standard'),
    ('b2000000-0000-0000-0000-000000000004', 'CryptoTrade Pro', 'financial_services', 'CH', '6211', 'high'),
    ('b2000000-0000-0000-0000-000000000005', 'HealthPlus Digital', 'healthcare', 'DE', '8099', 'low');

-- Payment methods
INSERT INTO payment_methods (payment_method_id, customer_id, type, provider, last_four, expiry_month, expiry_year, token, is_default) VALUES
    ('c3000000-0000-0000-0000-000000000001', 'a1000000-0000-0000-0000-000000000001', 'card', 'visa', '4242', 12, 2027, 'tok_visa_fr_01', TRUE),
    ('c3000000-0000-0000-0000-000000000002', 'a1000000-0000-0000-0000-000000000002', 'card', 'mastercard', '5555', 6, 2026, 'tok_mc_us_01', TRUE),
    ('c3000000-0000-0000-0000-000000000003', 'a1000000-0000-0000-0000-000000000003', 'digital_wallet', 'apple_pay', NULL, NULL, NULL, 'tok_apple_gb_01', TRUE),
    ('c3000000-0000-0000-0000-000000000004', 'a1000000-0000-0000-0000-000000000004', 'bank_transfer', 'sepa', '7890', NULL, NULL, 'tok_sepa_de_01', TRUE),
    ('c3000000-0000-0000-0000-000000000005', 'a1000000-0000-0000-0000-000000000005', 'card', 'visa', '1234', 3, 2028, 'tok_visa_jp_01', TRUE),
    ('c3000000-0000-0000-0000-000000000006', 'a1000000-0000-0000-0000-000000000006', 'card', 'visa', '9876', 9, 2027, 'tok_visa_fr_02', TRUE),
    ('c3000000-0000-0000-0000-000000000007', 'a1000000-0000-0000-0000-000000000007', 'card', 'mastercard', '3456', 11, 2026, 'tok_mc_ca_01', TRUE),
    ('c3000000-0000-0000-0000-000000000008', 'a1000000-0000-0000-0000-000000000008', 'digital_wallet', 'google_pay', NULL, NULL, NULL, 'tok_google_au_01', TRUE);

-- Transactions (sample across months)
INSERT INTO transactions (transaction_id, merchant_id, customer_id, payment_method_id, amount, currency, amount_usd, status, device_type, ip_address, created_at) VALUES
    ('d4000000-0000-0000-0000-000000000001', 'b2000000-0000-0000-0000-000000000001', 'a1000000-0000-0000-0000-000000000001', 'c3000000-0000-0000-0000-000000000001', 49.99, 'EUR', 54.24, 'successful', 'desktop', '86.75.30.100', '2025-01-15 10:30:00'),
    ('d4000000-0000-0000-0000-000000000002', 'b2000000-0000-0000-0000-000000000002', 'a1000000-0000-0000-0000-000000000002', 'c3000000-0000-0000-0000-000000000002', 129.90, 'USD', 129.90, 'successful', 'mobile', '72.14.207.99', '2025-01-20 14:15:00'),
    ('d4000000-0000-0000-0000-000000000003', 'b2000000-0000-0000-0000-000000000003', 'a1000000-0000-0000-0000-000000000003', 'c3000000-0000-0000-0000-000000000003', 22.50, 'GBP', 28.58, 'successful', 'mobile', '81.2.69.160', '2025-02-01 19:45:00'),
    ('d4000000-0000-0000-0000-000000000004', 'b2000000-0000-0000-0000-000000000004', 'a1000000-0000-0000-0000-000000000004', 'c3000000-0000-0000-0000-000000000004', 5000.00, 'CHF', 5600.00, 'successful', 'desktop', '178.82.100.1', '2025-02-10 08:00:00'),
    ('d4000000-0000-0000-0000-000000000005', 'b2000000-0000-0000-0000-000000000001', 'a1000000-0000-0000-0000-000000000005', 'c3000000-0000-0000-0000-000000000005', 99.00, 'JPY', 0.66, 'failed', 'tablet', '103.6.15.42', '2025-02-15 12:30:00'),
    ('d4000000-0000-0000-0000-000000000006', 'b2000000-0000-0000-0000-000000000002', 'a1000000-0000-0000-0000-000000000006', 'c3000000-0000-0000-0000-000000000006', 245.00, 'EUR', 265.83, 'successful', 'desktop', '93.184.216.34', '2025-03-01 16:20:00'),
    ('d4000000-0000-0000-0000-000000000007', 'b2000000-0000-0000-0000-000000000005', 'a1000000-0000-0000-0000-000000000007', 'c3000000-0000-0000-0000-000000000007', 75.00, 'CAD', 55.50, 'successful', 'mobile', '99.234.45.12', '2025-03-10 09:00:00'),
    ('d4000000-0000-0000-0000-000000000008', 'b2000000-0000-0000-0000-000000000003', 'a1000000-0000-0000-0000-000000000008', 'c3000000-0000-0000-0000-000000000008', 18.90, 'AUD', 12.29, 'successful', 'mobile', '103.224.182.100', '2025-03-15 20:10:00'),
    ('d4000000-0000-0000-0000-000000000009', 'b2000000-0000-0000-0000-000000000004', 'a1000000-0000-0000-0000-000000000002', 'c3000000-0000-0000-0000-000000000002', 15000.00, 'USD', 15000.00, 'successful', 'api', '198.51.100.5', '2025-03-20 03:15:00'),
    ('d4000000-0000-0000-0000-000000000010', 'b2000000-0000-0000-0000-000000000001', 'a1000000-0000-0000-0000-000000000001', 'c3000000-0000-0000-0000-000000000001', 49.99, 'EUR', 54.24, 'refunded', 'desktop', '86.75.30.100', '2025-04-01 11:00:00');

-- Refunds
INSERT INTO refunds (transaction_id, transaction_date, amount, currency, reason, status, initiated_by, created_at, completed_at) VALUES
    ('d4000000-0000-0000-0000-000000000010', '2025-04-01 11:00:00', 49.99, 'EUR', 'customer_request', 'completed', 'customer', '2025-04-05 09:00:00', '2025-04-05 09:01:30');

-- Fraud indicators
INSERT INTO fraud_indicators (transaction_id, transaction_date, anomaly_score, risk_level, rules_triggered, is_flagged, model_version) VALUES
    ('d4000000-0000-0000-0000-000000000004', '2025-02-10 08:00:00', 0.7200, 'high', ARRAY['high_amount', 'first_crypto_txn'], TRUE, 'v2.4.1'),
    ('d4000000-0000-0000-0000-000000000009', '2025-03-20 03:15:00', 0.9100, 'critical', ARRAY['high_amount', 'unusual_hour', 'velocity_spike'], TRUE, 'v2.4.1'),
    ('d4000000-0000-0000-0000-000000000001', '2025-01-15 10:30:00', 0.0500, 'low', ARRAY[]::TEXT[], FALSE, 'v2.4.1'),
    ('d4000000-0000-0000-0000-000000000002', '2025-01-20 14:15:00', 0.1200, 'low', ARRAY[]::TEXT[], FALSE, 'v2.4.1'),
    ('d4000000-0000-0000-0000-000000000006', '2025-03-01 16:20:00', 0.3500, 'medium', ARRAY['amount_above_avg'], FALSE, 'v2.4.1');
