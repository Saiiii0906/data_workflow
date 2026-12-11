# Project Plan: Daily E-Commerce Sales Reporting Pipeline

## 1. Objective
Automate daily e-commerce sales reporting by integrating three data sources (**Customer Database**, **Order Database**, and **Payment API**), enriching and analyzing the data using **SQL**, **Pandas**, **NumPy**, and **Scikit-Learn**, saving the report to **Google Sheets**, emailing a summary to the manager, and scheduling the workflow every day at **9:00 AM** via **Apache Airflow (Docker)**.

---

## 2. Source-to-Target Flow
```text
Extract (Customer DB + Order DB + Payment API)
   -> Transform (SQL joins + Pandas/NumPy KPIs + Scikit-Learn ML insights)
   -> Save (Google Sheets + local CSV/JSON archive)
   -> Email (HTML summary + CSV attachment to manager)
   -> Schedule (Apache Airflow 3.0.0 DAG daily @ 09:00 AM)
```

---

## 3. Data Contracts

### Source 1: Customer Database (`customers` table)
| Column | Type | Description |
|---|---|---|
| `customer_id` | TEXT (PK) | Unique customer identifier |
| `full_name` | TEXT | Customer name |
| `email` | TEXT | Customer contact email |
| `segment` | TEXT | `VIP`, `Returning`, or `New` |
| `region` | TEXT | Geographic region (`North`, `South`, `East`, `West`) |
| `signup_date` | DATE | Registration date |

### Source 2: Order Database (`orders` & `order_items` tables)
| Column | Type | Description |
|---|---|---|
| `order_id` | TEXT (PK) | Unique order identifier |
| `customer_id` | TEXT (FK) | References `customers.customer_id` |
| `order_timestamp` | DATETIME | Timestamp of order placement |
| `order_status` | TEXT | `completed`, `cancelled`, or `returned` |
| `gross_amount` | REAL | Pre-discount order total |
| `discount_amount` | REAL | Applied discount |

### Source 3: Payment API (JSON REST Payload)
| Field | Type | Description |
|---|---|---|
| `payment_id` | str | Payment gateway transaction ID |
| `order_id` | str | Associated order ID |
| `payment_method` | str | `card`, `upi`, `wallet`, `netbanking` |
| `payment_status` | str | `settled`, `failed`, or `refunded` |
| `paid_amount` | float | Amount settled by gateway |
| `processing_fee` | float | Gateway transaction fee |
| `settled_at` | str | ISO-8601 settlement timestamp |

---

## 4. Implementation Roadmap

### Step 1: Planning, Architecture & Environment
- Document pipeline blueprint in `plan.md` and `architecture.md`.
- Define Python dependencies (`pandas`, `numpy`, `scikit-learn`, `requests`, `gspread`, `google-auth`, `pytest`).
- Add `.env.example` and `.gitignore`.

### Step 2: SQL & Extract Layer (`sql/`, `src/ecommerce_pipeline/extract.py`)
- Create normalized DDL (`sql/schema.sql`) and 30-day deterministic seed data (`sql/seed_data.sql`) so historical trends exist for ML modeling.
- Write analytical SQL queries (`sql/extract_orders.sql`, `sql/extract_customers.sql`, `sql/daily_reconciliation.sql`) using CTEs and window functions.
- Build `extract.py` to pull Customer DB, Order DB, and Payment API (with retry logic and schema validation).

### Step 3: Transform & ML Layer (`src/ecommerce_pipeline/transform.py`)
- **Pandas & NumPy**: Join all three sources, handle missing/failed payments, calculate net revenue, AOV, payment success rate, fee margin, segment & category rollups.
- **Scikit-Learn**:
  - `IsolationForest` to score transactions and flag anomalous orders/payments.
  - `Ridge` regression trained on historical daily net revenue to predict next-day sales and measure variance vs. forecast.

### Step 4: Load (Google Sheets) & Notify (Email)
- `sheets_loader.py`: Upsert daily KPIs, regional/segment breakdown, and flagged anomalies into Google Sheets via `gspread` (with safe local CSV/JSON dry-run fallback).
- `email_notifier.py`: Render a responsive HTML executive brief with KPIs, ML forecast, anomaly alerts, and CSV attachment via SMTP (with `.eml`/HTML preview fallback).

### Step 5: Apache Airflow 3.0.0 Orchestration & Verification
- `dags/daily_sales_report_dag.py`: TaskFlow API (`airflow.sdk`) DAG scheduled at `0 9 * * *` (`catchup=False`, retries enabled).
- `Dockerfile`: Extends `apache/airflow:3.0.0` with project dependencies for the user's `~/airflow-docker` setup.
- `tests/test_pipeline.py`: Automated tests covering SQL, extraction, ML transformation, dry-run exports, and DAG validation.
