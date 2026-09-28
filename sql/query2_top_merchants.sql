-- Query 2: Top 3 Merchants per Category by Revenue Using DENSE_RANK() Window Function

WITH category_merchant_revenue AS (
    SELECT
        dt,
        merchant_category,
        merchant_name,
        merchant_city,
        COUNT(txn_id) AS transaction_count,
        ROUND(SUM(amount), 2) AS total_revenue_inr,
        DENSE_RANK() OVER (
            PARTITION BY merchant_category
            ORDER BY SUM(amount) DESC
        ) AS rank_in_category
    FROM fact_transactions
    WHERE status = 'SUCCESS'
      AND dt = '2026-09-01'
    GROUP BY dt, merchant_category, merchant_name, merchant_city
)
SELECT
    dt,
    merchant_category,
    rank_in_category,
    merchant_name,
    merchant_city,
    transaction_count,
    total_revenue_inr
FROM category_merchant_revenue
WHERE rank_in_category <= 3
ORDER BY merchant_category ASC, rank_in_category ASC;
