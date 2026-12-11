-- Extract customers with computed tenure relative to the report date
SELECT
    customer_id,
    full_name,
    email,
    segment,
    region,
    signup_date,
    CAST(julianday(:report_date) - julianday(signup_date) AS INTEGER) AS tenure_days
FROM customers
ORDER BY customer_id;
