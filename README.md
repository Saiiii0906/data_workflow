# Automated Daily E-Commerce Sales Reporting Pipeline

An end-to-end data engineering and ML automation pipeline that consolidates **Customer Database**, **Order Database**, and **Payment API** data into a daily executive sales report, exports it to **Google Sheets**, emails the summary and CSV report to the manager, and runs automatically every day at **9:00 AM** using **Apache Airflow 3.0.0** in Docker.

> Problem specification: see [`task.md`](./task.md) | Engineering plan: [`plan.md`](./plan.md) | System design: [`architecture.md`](./architecture.md)

---

## Pipeline Flow

```text
Extract (Customer DB + Order DB + Payment API)
   -> Transform (SQL CTEs/Window Functions + Pandas/NumPy KPIs + Scikit-Learn ML)
   -> Save (Google Sheets + Local CSV/JSON Archive)
   -> Email Manager (HTML Executive Brief + CSV Attachment)
   -> Schedule (Apache Airflow 3.0.0 DAG @ 0 9 * * * — Daily 9:00 AM)
```

---

## Tech Stack & Capabilities

- **SQL (`sql/`)**:
  - Normalized Customer (`customers`) and Order (`orders`, `order_items`) schemas.
  - Analytical extraction queries using CTEs, `LEFT JOIN`, `GROUP_CONCAT`, `julianday()`, and window functions (`ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_timestamp)`).
- **Python, Pandas & NumPy (`src/ecommerce_pipeline/`)**:
  - Multi-source reconciliation across SQLite databases and REST Payment API JSON payloads (with `urllib3` retry/backoff and required-field validation).
  - Vectorized financial KPIs: gross sales, discounts, realized revenue, payment processing fees, net revenue, average order value (AOV), payment success rate, reconciliation gap, and segment/region & category/payment-method rollups.
- **Scikit-Learn (`src/ecommerce_pipeline/transform.py`)**:
  - **Anomaly Detection (`IsolationForest`)**: Scales order/payment features (`StandardScaler`) across a 30-day rolling window to flag suspicious high-value, high-discount, or outlier orders.
  - **Revenue Forecasting (`Ridge`)**: Trains on historical daily net revenue with trend (`day_index`), cyclical weekday seasonality (`sin`/`cos`), and lagged 3-day rolling averages to compute forecast variance and next-day projected revenue.
- **Google Sheets & Email (`sheets_loader.py`, `email_notifier.py`)**:
  - **Google Sheets**: Idempotent date-keyed KPI upserts and daily segment/anomaly worksheets via `gspread` + Google Service Account credentials, with automatic local CSV/JSON archive fallback (`output/sheets_export/`).
  - **Email Notification**: Renders an HTML executive summary + plain-text fallback + attached CSV report via SMTP (`smtplib`), with local `.html` and `.eml` preview generation (`output/emails/`) when SMTP credentials are omitted.
- **Apache Airflow 3.0.0 (`dags/daily_sales_report_dag.py`)**:
  - Built with Airflow 3.0 TaskFlow SDK (`airflow.sdk` `@dag` and `@task`).
  - Runs parallel extraction tasks (`extract_customer_data`, `extract_order_data`, `extract_payment_data`) feeding `transform_and_score -> save_report_to_sheets -> email_report_to_manager` on cron `0 9 * * *` (`Asia/Kolkata` by default).

---

## Repository Structure

```text
.
├── task.md                         # Original problem context & requirements
├── README.md                       # Project guide, setup, and runbook
├── plan.md                         # Engineering plan, data contracts, roadmap
├── architecture.md                 # Mermaid architecture & DAG task dependency diagrams
├── requirements.txt                # Python dependencies
├── .env.example                    # Environment configuration template
├── Dockerfile                      # Extends apache/airflow:3.0.0 with project packages
├── docker-compose.airflow.yaml     # Override file for ~/airflow-docker (includes dag-processor)
├── sql/
│   ├── customer_schema.sql         # Customer DB DDL
│   ├── order_schema.sql            # Order & Order Items DB DDL
│   ├── extract_customers.sql       # Customer extraction + tenure calculation
│   └── extract_orders.sql          # Order + item aggregation + customer order sequence
├── src/ecommerce_pipeline/
│   ├── config.py                   # Environment-backed PipelineConfig
│   ├── db_init.py                  # Deterministic 30-day demo seeder (DBs + Payment JSON)
│   ├── extract.py                  # SQL DB extractors + retrying Payment API client
│   ├── transform.py                # Pandas/NumPy KPIs + IsolationForest + Ridge forecast
│   ├── sheets_loader.py            # Google Sheets (gspread) + local CSV/JSON export
│   ├── email_notifier.py           # SMTP HTML + CSV emailer + local .html/.eml preview
│   └── pipeline.py                 # Standalone CLI runner
├── dags/
│   └── daily_sales_report_dag.py   # Airflow 3.0.0 DAG scheduled daily at 9:00 AM
└── tests/
    └── test_pipeline.py            # Unit & integration test suite
```

---

## Quickstart (Local Python)

1. **Create and activate a virtual environment, then install dependencies:**
   ```bash
   python3 -m venv .venv
   .venv/bin/pip install -r requirements.txt
   ```

2. **Run the full pipeline end-to-end (sandbox mode):**
   ```bash
   PYTHONPATH=src .venv/bin/python -m ecommerce_pipeline.pipeline --force-seed
   ```
   This seeds 30 days of synthetic Customer, Order, and Payment data, runs SQL extraction + Pandas/Scikit-Learn analytics, writes Google Sheets CSV/JSON exports to `output/sheets_export/<date>/`, and saves `.html`/`.eml` email previews to `output/emails/`.

3. **Run the automated test suite:**
   ```bash
   PYTHONPATH=src .venv/bin/pytest -v
   ```

---

## Running with Apache Airflow 3.0.0 (Docker)

1. **Start Docker Desktop**, then launch Airflow using your `~/airflow-docker/docker-compose.yaml` combined with this repository's [`docker-compose.airflow.yaml`](./docker-compose.airflow.yaml) (which installs Python packages via [`Dockerfile`](./Dockerfile), mounts `dags/`, `src/`, `sql/`, `data/`, `output/`, and enables Airflow 3.0's `airflow-dag-processor` service):
   ```bash
   cd ~/airflow-docker
   docker compose -f docker-compose.yaml -f /Users/srisaikiranktambalkar/Desktop/Mine/projects/Data_workflow/docker-compose.airflow.yaml up -d --build
   ```

2. **Sign in to the Airflow UI:**
   - Open `http://localhost:8080`
   - **Username:** `airflow`
   - **Password:** `airflow`

3. **Enable & test the DAG:**
   - Unpause **`daily_sales_report`** in the UI (or via CLI: `docker exec airflow-docker-airflow-apiserver-1 airflow dags unpause daily_sales_report`).
   - Trigger a manual test run anytime from the UI or let it execute automatically at **09:00 AM** (`0 9 * * *`).

---

## Configuration (`.env`)

Copy `.env.example` to `.env` to connect live external services:

| Variable | Purpose | Local Default Behavior |
|---|---|---|
| `PIPELINE_TIMEZONE` | Schedule & report timezone | `Asia/Kolkata` |
| `CUSTOMER_DB_PATH` / `ORDER_DB_PATH` | SQLite database file paths | `./data/customers.db`, `./data/orders.db` |
| `PAYMENT_API_URL` / `PAYMENT_API_TOKEN` | REST endpoint & Bearer token | Reads `./data/payment_api_feed.json` if blank |
| `GOOGLE_SHEETS_CREDENTIALS_PATH` | Service Account JSON key path | Exports CSV/JSON to `./output/sheets_export/` if blank |
| `GOOGLE_SHEETS_SPREADSHEET_ID` | Target Google Sheet ID | Local export mode if blank |
| `SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASSWORD` | Outbound email server settings | Saves `.html` & `.eml` previews to `./output/emails/` if blank |
| `EMAIL_FROM`, `MANAGER_EMAIL` | Sender and recipient addresses | `analytics@ecommerce-demo.local` -> `manager@ecommerce-demo.local` |
