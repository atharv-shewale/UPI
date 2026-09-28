SELECT
    merchant_category,
    payment_method,
    COUNT(txn_id) AS total_attempts,
    COUNT(CASE WHEN status = 'FAILED' THEN 1 END) AS failed_attempts,
    ROUND(
        CAST(COUNT(CASE WHEN status = 'FAILED' THEN 1 END) AS DOUBLE) / CAST(COUNT(txn_id) AS DOUBLE) * 100.0,
        2
    ) AS failure_rate_pct,
    ROUND(
        SUM(CASE WHEN status = 'FAILED' THEN amount ELSE 0.0 END),
        2
    ) AS failed_volume_at_risk_inr
FROM fact_transactions
WHERE dt = '2026-09-01'
GROUP BY merchant_category, payment_method
ORDER BY failure_rate_pct DESC, total_attempts DESC
