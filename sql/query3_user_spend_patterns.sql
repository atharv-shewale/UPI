-- Query 3: User Spend Patterns: 7-Day Rolling Spend, Running Cumulative Spend & DoD Growth

WITH daily_spend AS (
    SELECT
        user_id,
        user_city,
        dt,
        ROUND(SUM(amount), 2) AS day_spend
    FROM fact_transactions
    WHERE status = 'SUCCESS'
    GROUP BY user_id, user_city, dt
)
SELECT
    user_id,
    user_city,
    dt,
    day_spend,
    ROUND(SUM(day_spend) OVER (
        PARTITION BY user_id
        ORDER BY dt
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ), 2) AS cumulative_running_spend,
    ROUND(AVG(day_spend) OVER (
        PARTITION BY user_id
        ORDER BY dt
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ), 2) AS rolling_7d_avg_spend,
    ROUND(day_spend - COALESCE(LAG(day_spend, 1) OVER (
        PARTITION BY user_id
        ORDER BY dt
    ), 0.0), 2) AS dod_spend_growth
FROM daily_spend
ORDER BY user_id ASC, dt ASC
LIMIT 50;
