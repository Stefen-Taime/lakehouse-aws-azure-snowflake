-- ──────────────────────────────────────────────
-- Athena Time Travel Queries — Loi 25 Audit
-- Iceberg time travel via snapshot IDs and timestamps
-- ──────────────────────────────────────────────

-- ============================================
-- L-01: Audit J-7 — Reconstituer l'etat d'un claim il y a 7 jours
-- ============================================

-- List available snapshots
SELECT *
FROM vitrex_poc_dev.analytics_claims.snapshots
ORDER BY committed_at DESC
LIMIT 20;

-- Query data as of 7 days ago
SELECT *
FROM vitrex_poc_dev.analytics_claims
FOR TIMESTAMP AS OF (CURRENT_TIMESTAMP - INTERVAL '7' DAY)
WHERE claim_id = 'CLM-20260310-00001';

-- ============================================
-- L-02: Audit avant/apres correction
-- Compare two snapshots to see what changed
-- ============================================

-- Get snapshot IDs
SELECT snapshot_id, committed_at, operation, summary
FROM vitrex_poc_dev.analytics_claims.snapshots
ORDER BY committed_at DESC
LIMIT 5;

-- Before correction (replace SNAPSHOT_ID_BEFORE with actual ID)
-- SELECT * FROM vitrex_poc_dev.analytics_claims
-- FOR VERSION AS OF <SNAPSHOT_ID_BEFORE>
-- WHERE claim_id = 'CLM-XXXXX';

-- After correction (replace SNAPSHOT_ID_AFTER with actual ID)
-- SELECT * FROM vitrex_poc_dev.analytics_claims
-- FOR VERSION AS OF <SNAPSHOT_ID_AFTER>
-- WHERE claim_id = 'CLM-XXXXX';

-- ============================================
-- L-03: Droit a l'effacement — Loi 25
-- Verify customer data is properly masked after deletion request
-- ============================================

-- Check current state: customer should be masked
SELECT
    claim_id,
    customer_id,
    policy_number,
    LENGTH(customer_id) AS customer_id_length,
    LENGTH(policy_number) AS policy_number_length
FROM vitrex_poc_dev.analytics_claims
WHERE claim_id = 'CLM-20260310-00001';

-- Check historical state: verify data existed before masking
-- SELECT customer_id, policy_number
-- FROM vitrex_poc_dev.analytics_claims
-- FOR TIMESTAMP AS OF (CURRENT_TIMESTAMP - INTERVAL '30' DAY)
-- WHERE claim_id = 'CLM-20260310-00001';

-- ============================================
-- Snapshot Retention Check
-- Verify snapshots are retained for 90+ days (Loi 25 requirement)
-- ============================================

SELECT
    MIN(committed_at) AS oldest_snapshot,
    MAX(committed_at) AS newest_snapshot,
    COUNT(*) AS total_snapshots,
    DATE_DIFF('day', MIN(committed_at), MAX(committed_at)) AS retention_days,
    CASE
        WHEN DATE_DIFF('day', MIN(committed_at), CURRENT_TIMESTAMP) >= 90 THEN 'OK'
        ELSE 'BUILDING (< 90 days of data)'
    END AS retention_status
FROM vitrex_poc_dev.analytics_claims.snapshots;

-- ============================================
-- MERGE Idempotency Test
-- Run the same batch twice and verify identical results
-- ============================================

SELECT
    s1.snapshot_id AS snapshot_1,
    s2.snapshot_id AS snapshot_2,
    s1.summary['total-records'] AS records_snap1,
    s2.summary['total-records'] AS records_snap2,
    CASE
        WHEN s1.summary['total-records'] = s2.summary['total-records'] THEN 'IDEMPOTENT'
        ELSE 'NOT IDEMPOTENT — INVESTIGATE'
    END AS status
FROM vitrex_poc_dev.analytics_claims.snapshots s1
JOIN vitrex_poc_dev.analytics_claims.snapshots s2
    ON s2.committed_at > s1.committed_at
WHERE s1.committed_at >= CURRENT_TIMESTAMP - INTERVAL '1' HOUR
ORDER BY s1.committed_at DESC
LIMIT 1;
