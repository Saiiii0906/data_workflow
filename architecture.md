# System Architecture: Automated Daily Sales Pipeline

## 1. High-Level Architecture

```mermaid
flowchart LR
    subgraph Sources["1. Data Sources"]
        CDB[("Customer DB\n(SQLite / Postgres)")]
        ODB[("Order DB\n(SQLite / Postgres)")]
        PAPI["Payment API\n(REST JSON / Mock Feed)"]
    end

    subgraph Extract["2. Extract Layer"]
        SQL["SQL Queries\n(CTEs + Window Functions)"]
        EXT["extract.py\n(DB + Retrying HTTP Client)"]
    end

    subgraph Transform["3. Transform & ML Layer"]
        PD["Pandas / NumPy\n(Join, Clean, KPIs)"]
        ML1["Scikit-Learn IsolationForest\n(Anomaly Detection)"]
        ML2["Scikit-Learn Ridge\n(Next-Day Revenue Forecast)"]
    end

    subgraph LoadNotify["4. Load & Notify"]
        GS["Google Sheets\n(gspread / Local CSV Fallback)"]
        EM["Email Manager\n(SMTP HTML + CSV / Local .eml)"]
    end

    subgraph Orchestrator["5. Apache Airflow 3.0.0 (Docker)"]
        DAG["daily_sales_report_dag\nCron: 0 9 * * * (09:00 AM)"]
    end

    CDB --> SQL --> EXT
    ODB --> SQL --> EXT
    PAPI --> EXT
    EXT --> PD
    PD --> ML1 --> GS
    PD --> ML2 --> GS
    GS --> EM
    DAG -. orchestrates .-> EXT
    DAG -. orchestrates .-> PD
    DAG -. orchestrates .-> GS
    DAG -. orchestrates .-> EM
```

---

## 2. Airflow Task Dependency Graph (`0 9 * * *`)

```mermaid
flowchart TD
    T0["init_sources_if_needed\n(Ensure demo DBs & API seed exist)"]
    T1["extract_customers\n(SQL -> staging JSON/Parquet)"]
    T2["extract_orders\n(SQL -> staging JSON/Parquet)"]
    T3["extract_payments\n(REST API -> staging JSON)"]
    T4["transform_and_score\n(Pandas + NumPy + Scikit-Learn)"]
    T5["save_to_google_sheets\n(gspread API / CSV fallback)"]
    T6["email_manager_report\n(SMTP HTML + CSV attachment)"]

    T0 --> T1
    T0 --> T2
    T0 --> T3
    T1 --> T4
    T2 --> T4
    T3 --> T4
    T4 --> T5
    T5 --> T6
```

---

## 3. Component Design Decisions

### Why Separate Extract Tasks in Airflow?
Running `extract_customers`, `extract_orders`, and `extract_payments` as parallel upstream tasks in Airflow (`CeleryExecutor`) isolates source failures: if the Payment API experiences a transient 5xx timeout, Airflow retries only `extract_payments` without re-querying the Customer and Order databases.

### Why XCom-Safe Staging Files Instead of Large XCom Payloads?
Passing large DataFrames directly through Airflow XCom bloats the PostgreSQL metadata DB. Instead, tasks persist intermediate artifacts in `DATA_DIR/staging/<execution_date>/` and pass lightweight file paths / summary metadata via XCom.

### SQL vs. Pandas Responsibility Split
- **SQL (`sql/`)** handles filtering, type-safe table joins (`orders` + `order_items`), and window aggregations (`ROW_NUMBER()`, `SUM() OVER`) close to the storage engine.
- **Pandas & NumPy (`transform.py`)** handle cross-source reconciliation (DB orders vs. external Payment API JSON), missing-payment detection, and vectorized KPIs.
- **Scikit-Learn (`transform.py`)** adds operational intelligence:
  - **Anomaly Detection (`IsolationForest`)**: Surfaces suspicious high-discount, high-fee, or outlier-value orders before the manager reviews the sheet.
  - **Forecasting (`Ridge`)**: Uses rolling 30-day revenue trends and day-of-week features to project tomorrow's expected revenue.

### Safe Local & Production Modes
Both `sheets_loader.py` and `email_notifier.py` implement a **credentials-aware adapter pattern**:
- **Production mode** (when `GOOGLE_SHEETS_CREDENTIALS_PATH` / `SMTP_HOST` are configured): writes live to Google Sheets and sends real emails.
- **Dry-run / Local sandbox mode** (default): writes exact worksheet CSV/JSON snapshots to `output/sheets_export/` and renders `.html` + `.eml` files to `output/emails/`. This makes the pipeline 100% runnable and testable locally without external secrets.

---

## 4. Docker Airflow Integration
Your local setup in `~/airflow-docker` uses **Apache Airflow 3.0.0** (`CeleryExecutor`, Postgres 16, Redis 7.2).
To run this project inside Airflow Docker:
1. Build the custom image using the repository's `Dockerfile` (extends `apache/airflow:3.0.0` with `requirements.txt`).
2. Mount `./dags` -> `/opt/airflow/dags`, `./src` -> `/opt/airflow/src`, `./sql` -> `/opt/airflow/sql`, and `./data` -> `/opt/airflow/data`, with `PYTHONPATH=/opt/airflow/src`.
3. Enable `daily_sales_report` in the Airflow UI (`http://localhost:8080`). The DAG runs daily at **9:00 AM** (`0 9 * * *`).
