-- Query 4: Merchant Failure Rates Analysis by Category & Payment Method

SELECT
    merchant_category,
    payment_method,
    COUNT(txn_id) AS total_attempts,
    COUNT(CASE WHEN status = 'FAILED' THEN 1 END) AS failed_attempts,
    ROUND(
        COUNT(CASE WHEN status = 'FAILED' THEN 1.0 END) / COUNT(txn_id) * 100,
        2
    ) AS failure_rate_pct,
    ROUND(
        SUM(CASE WHEN status = 'FAILED' THEN amount ELSE 0.0 END),
        2
    ) AS failed_volume_at_risk_inr
FROM fact_transactions
WHERE dt = '2026-09-01'
GROUP BY merchant_category, payment_method
ORDER BY failure_rate_pct DESC, total_attempts DESC;
