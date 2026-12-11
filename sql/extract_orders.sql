-- Extract orders enriched with item-level totals and customer purchase sequence.
-- Pulls the trailing window [window_start, report_date] so downstream ML models
-- have multi-day history for trend forecasting and anomaly scoring.
WITH item_agg AS (
    SELECT
        order_id,
        SUM(quantity) AS total_units,
        COUNT(*) AS distinct_skus,
        GROUP_CONCAT(DISTINCT category) AS categories,
        MAX(category) AS primary_category,
        ROUND(SUM(quantity * unit_price), 2) AS items_subtotal
    FROM order_items
    GROUP BY order_id
),
ordered_history AS (
    SELECT
        o.order_id,
        o.customer_id,
        o.order_timestamp,
        SUBSTR(o.order_timestamp, 1, 10) AS order_date,
        o.order_status,
        o.gross_amount,
        o.discount_amount,
        COALESCE(i.total_units, 1) AS total_units,
        COALESCE(i.distinct_skus, 1) AS distinct_skus,
        COALESCE(i.primary_category, 'General') AS primary_category,
        COALESCE(i.items_subtotal, o.gross_amount) AS items_subtotal,
        ROW_NUMBER() OVER (
            PARTITION BY o.customer_id
            ORDER BY o.order_timestamp ASC
        ) AS customer_order_seq
    FROM orders o
    LEFT JOIN item_agg i
        ON o.order_id = i.order_id
    WHERE SUBSTR(o.order_timestamp, 1, 10) BETWEEN :window_start AND :report_date
)
SELECT *
FROM ordered_history
ORDER BY order_timestamp ASC, order_id ASC;
