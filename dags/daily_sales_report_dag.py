"""Apache Airflow 3.0.0 DAG: Automated Daily E-Commerce Sales Report at 9:00 AM."""

from __future__ import annotations

import os
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task

# Ensure `ecommerce_pipeline` is importable inside Airflow Docker (/opt/airflow/src)
# as well as when parsed directly from the repository root.
_CANDIDATE_SRC_DIRS = [
    Path(__file__).resolve().parents[1] / "src",
    Path("/opt/airflow/src"),
]
for _src_dir in _CANDIDATE_SRC_DIRS:
    if _src_dir.exists() and str(_src_dir) not in sys.path:
        sys.path.insert(0, str(_src_dir))

try:
    import pendulum

    _TZ = os.getenv("PIPELINE_TIMEZONE", "Asia/Kolkata")
    _START_DATE = pendulum.datetime(2026, 12, 1, tz=_TZ)
except ImportError:
    _START_DATE = datetime(2026, 12, 1)


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="daily_sales_report",
    description="Extract (Customer DB, Order DB, Payment API) -> Transform (Pandas/SQL/ML) -> Save (Google Sheets) -> Email Manager daily at 9 AM",
    start_date=_START_DATE,
    schedule="0 9 * * *",
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["ecommerce", "sales", "etl", "ml"],
)
def daily_sales_report_dag():
    """Orchestrate the daily 9:00 AM e-commerce sales pipeline."""

    @task
    def prepare_sources(ds: str | None = None) -> str:
        from ecommerce_pipeline.config import PipelineConfig
        from ecommerce_pipeline.db_init import ensure_demo_sources

        report_date = ds or date.today().isoformat()
        config = PipelineConfig.from_env()
        ensure_demo_sources(config, reference_date=report_date, force=False)
        return report_date

    @task
    def extract_customer_data(report_date: str) -> str:
        from ecommerce_pipeline.config import PipelineConfig
        from ecommerce_pipeline.extract import extract_customers

        return extract_customers(PipelineConfig.from_env(), report_date)

    @task
    def extract_order_data(report_date: str) -> str:
        from ecommerce_pipeline.config import PipelineConfig
        from ecommerce_pipeline.extract import extract_orders

        return extract_orders(PipelineConfig.from_env(), report_date)

    @task
    def extract_payment_data(report_date: str) -> str:
        from ecommerce_pipeline.config import PipelineConfig
        from ecommerce_pipeline.extract import extract_payments

        return extract_payments(PipelineConfig.from_env(), report_date)

    @task
    def transform_and_score(
        report_date: str,
        customers_path: str,
        orders_path: str,
        payments_path: str,
    ) -> dict:
        from ecommerce_pipeline.config import PipelineConfig
        from ecommerce_pipeline.transform import transform_and_analyze

        return transform_and_analyze(
            config=PipelineConfig.from_env(),
            report_date=report_date,
            customers_path=customers_path,
            orders_path=orders_path,
            payments_path=payments_path,
        )

    @task
    def save_report_to_sheets(report_date: str, transform_result: dict) -> dict:
        from ecommerce_pipeline.config import PipelineConfig
        from ecommerce_pipeline.sheets_loader import save_to_google_sheets

        return save_to_google_sheets(
            config=PipelineConfig.from_env(),
            report_date=report_date,
            report_json_path=transform_result["report_json_path"],
        )

    @task
    def email_report_to_manager(
        report_date: str,
        transform_result: dict,
        sheets_result: dict,
    ) -> dict:
        from ecommerce_pipeline.config import PipelineConfig
        from ecommerce_pipeline.email_notifier import send_manager_email

        return send_manager_email(
            config=PipelineConfig.from_env(),
            report_date=report_date,
            report_json_path=transform_result["report_json_path"],
            sheets_result=sheets_result,
        )

    report_date = prepare_sources()
    customers_path = extract_customer_data(report_date)
    orders_path = extract_order_data(report_date)
    payments_path = extract_payment_data(report_date)

    transformed = transform_and_score(
        report_date=report_date,
        customers_path=customers_path,
        orders_path=orders_path,
        payments_path=payments_path,
    )
    sheets_res = save_report_to_sheets(report_date=report_date, transform_result=transformed)
    email_report_to_manager(
        report_date=report_date,
        transform_result=transformed,
        sheets_result=sheets_res,
    )


daily_sales_report_dag()
