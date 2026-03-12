-- ──────────────────────────────────────────────
-- Athena Quality Checks — Vitrex Canada POC
-- Run against Glue Catalog Iceberg tables
-- ──────────────────────────────────────────────

-- ============================================
-- 1. Volume Daily Check
-- Alert if >30% deviation from 7-day rolling average
-- ============================================

WITH daily_volumes AS (
    SELECT
        processing_date,
        COUNT(*) AS record_count
    FROM vitrex_poc_dev.analytics_service_orders
    WHERE processing_date >= CURRENT_DATE - INTERVAL '14' DAY
    GROUP BY processing_date
),
rolling_avg AS (
    SELECT
        processing_date,
        record_count,
        AVG(record_count) OVER (
            ORDER BY processing_date
            ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING
        ) AS avg_7d
    FROM daily_volumes
)
SELECT
    processing_date,
    record_count,
    ROUND(avg_7d, 0) AS avg_7d,
    ROUND((record_count - avg_7d) / avg_7d * 100, 1) AS deviation_pct,
    CASE
        WHEN ABS((record_count - avg_7d) / avg_7d) > 0.30 THEN 'ALERT'
        ELSE 'OK'
    END AS status
FROM rolling_avg
WHERE processing_date = CURRENT_DATE;

-- ============================================
-- 2. Repair / Replace Ratio Check
-- Must stay between 20% and 45%
-- ============================================

SELECT
    processing_date,
    COUNT(CASE WHEN service_type = 'REPAIR' THEN 1 END) AS repairs,
    COUNT(CASE WHEN service_type = 'REPLACE' THEN 1 END) AS replacements,
    ROUND(
        CAST(COUNT(CASE WHEN service_type = 'REPAIR' THEN 1 END) AS DOUBLE)
        / COUNT(*) * 100, 1
    ) AS repair_pct,
    CASE
        WHEN CAST(COUNT(CASE WHEN service_type = 'REPAIR' THEN 1 END) AS DOUBLE) / COUNT(*) BETWEEN 0.20 AND 0.45 THEN 'OK'
        ELSE 'ALERT'
    END AS status
FROM vitrex_poc_dev.analytics_service_orders
WHERE processing_date = CURRENT_DATE
GROUP BY processing_date;

-- ============================================
-- 3. Insurance Payment Split Check
-- Must stay between 55% and 75%
-- ============================================

SELECT
    processing_date,
    ROUND(
        CAST(COUNT(CASE WHEN payment_type = 'INSURANCE' THEN 1 END) AS DOUBLE)
        / COUNT(*) * 100, 1
    ) AS insurance_pct,
    CASE
        WHEN CAST(COUNT(CASE WHEN payment_type = 'INSURANCE' THEN 1 END) AS DOUBLE) / COUNT(*) BETWEEN 0.55 AND 0.75 THEN 'OK'
        ELSE 'ALERT'
    END AS status
FROM vitrex_poc_dev.analytics_service_orders
WHERE processing_date = CURRENT_DATE
GROUP BY processing_date;

-- ============================================
-- 4. Duplicate Check — Service Orders
-- ============================================

SELECT
    work_order_id,
    COUNT(*) AS occurrence_count
FROM vitrex_poc_dev.analytics_service_orders
WHERE processing_date = CURRENT_DATE
GROUP BY work_order_id
HAVING COUNT(*) > 1;

-- ============================================
-- 5. Duplicate Check — Claims
-- ============================================

SELECT
    claim_id,
    COUNT(*) AS occurrence_count
FROM vitrex_poc_dev.analytics_claims
WHERE processing_date = CURRENT_DATE
GROUP BY claim_id
HAVING COUNT(*) > 1;

-- ============================================
-- 6. Amount Consistency — Claims
-- approved_amount_cad should never exceed claim_amount_cad
-- ============================================

SELECT
    claim_id,
    claim_amount_cad,
    approved_amount_cad,
    delta_amount_cad
FROM vitrex_poc_dev.analytics_claims
WHERE approved_amount_cad > claim_amount_cad
    AND processing_date >= CURRENT_DATE - INTERVAL '7' DAY;

-- ============================================
-- 7. Fraud Rate Check
-- Should be between 1% and 8%
-- ============================================

SELECT
    processing_date,
    COUNT(*) AS total_claims,
    COUNT(CASE WHEN fraud_flag = true THEN 1 END) AS fraud_claims,
    ROUND(
        CAST(COUNT(CASE WHEN fraud_flag = true THEN 1 END) AS DOUBLE)
        / COUNT(*) * 100, 2
    ) AS fraud_rate_pct,
    CASE
        WHEN CAST(COUNT(CASE WHEN fraud_flag = true THEN 1 END) AS DOUBLE) / COUNT(*) BETWEEN 0.01 AND 0.08 THEN 'OK'
        ELSE 'ALERT'
    END AS status
FROM vitrex_poc_dev.analytics_claims
WHERE processing_date >= CURRENT_DATE - INTERVAL '7' DAY
GROUP BY processing_date
ORDER BY processing_date;

-- ============================================
-- 8. PII Masking Verification
-- Ensure customer_id and vehicle_vin are SHA-256 hashed (64 chars hex)
-- ============================================

SELECT
    'service_orders' AS source,
    COUNT(*) AS total,
    COUNT(CASE WHEN LENGTH(customer_id) = 64 THEN 1 END) AS hashed_customer,
    COUNT(CASE WHEN LENGTH(vehicle_vin) = 64 THEN 1 END) AS hashed_vin,
    CASE
        WHEN COUNT(CASE WHEN LENGTH(customer_id) != 64 THEN 1 END) = 0
            AND COUNT(CASE WHEN LENGTH(vehicle_vin) != 64 THEN 1 END) = 0
        THEN 'OK'
        ELSE 'ALERT — PII NOT MASKED'
    END AS status
FROM vitrex_poc_dev.stage_service_orders
WHERE processing_date = CURRENT_DATE;
