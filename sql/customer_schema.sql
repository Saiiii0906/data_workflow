-- Customer Database Schema (Source 1)
CREATE TABLE IF NOT EXISTS customers (
    customer_id TEXT PRIMARY KEY,
    full_name TEXT NOT NULL,
    email TEXT NOT NULL UNIQUE,
    segment TEXT NOT NULL CHECK (segment IN ('VIP', 'Returning', 'New')),
    region TEXT NOT NULL CHECK (region IN ('North', 'South', 'East', 'West')),
    signup_date TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_customers_segment_region
    ON customers (segment, region);
