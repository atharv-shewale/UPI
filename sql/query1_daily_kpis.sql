-- Query 1: Daily UPI KPIs with Partition Pruning
-- Cost Awareness: By specifying 'WHERE dt = :target_date', query engine skips scanning all other date directories.

SELECT
    dt,
    COUNT(txn_id) AS total_txns,
    COUNT(CASE WHEN status = 'SUCCESS' THEN 1 END) AS successful_txns,
    COUNT(CASE WHEN status = 'FAILED' THEN 1 END) AS failed_txns,
    ROUND(COUNT(CASE WHEN status = 'SUCCESS' THEN 1.0 END) / COUNT(txn_id) * 100, 2) AS success_rate_pct,
    ROUND(SUM(CASE WHEN status = 'SUCCESS' THEN amount ELSE 0.0 END), 2) AS total_settled_amount_inr,
    ROUND(AVG(CASE WHEN status = 'SUCCESS' THEN amount END), 2) AS avg_ticket_size_inr
FROM fact_transactions
WHERE dt = '2026-09-01'
GROUP BY dt;
