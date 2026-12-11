"""CLI entrypoint to run the entire daily sales reporting pipeline end-to-end."""

from __future__ import annotations

import argparse
import json
from datetime import date
from typing import Any

from .config import PipelineConfig
from .db_init import ensure_demo_sources
from .email_notifier import send_manager_email
from .extract import extract_customers, extract_orders, extract_payments
from .sheets_loader import save_to_google_sheets
from .transform import transform_and_analyze


def run_pipeline(report_date: str | None = None, force_seed: bool = False) -> dict[str, Any]:
    """Execute Extract -> Transform -> Save (Google Sheets) -> Email Manager."""
    target_date = report_date or date.today().isoformat()
    config = PipelineConfig.from_env()

    init_info = ensure_demo_sources(config, reference_date=target_date, force=force_seed)
    customers_path = extract_customers(config, target_date)
    orders_path = extract_orders(config, target_date)
    payments_path = extract_payments(config, target_date)

    transform_result = transform_and_analyze(
        config=config,
        report_date=target_date,
        customers_path=customers_path,
        orders_path=orders_path,
        payments_path=payments_path,
    )
    sheets_result = save_to_google_sheets(
        config=config,
        report_date=target_date,
        report_json_path=transform_result["report_json_path"],
    )
    email_result = send_manager_email(
        config=config,
        report_date=target_date,
        report_json_path=transform_result["report_json_path"],
        sheets_result=sheets_result,
    )

    return {
        "report_date": target_date,
        "init": init_info,
        "extract": {
            "customers_path": customers_path,
            "orders_path": orders_path,
            "payments_path": payments_path,
        },
        "transform": transform_result,
        "sheets": sheets_result,
        "email": email_result,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Daily E-Commerce Sales Pipeline.")
    parser.add_argument("--date", help="Report date in YYYY-MM-DD (defaults to today).")
    parser.add_argument(
        "--force-seed",
        action="store_true",
        help="Re-seed demo SQLite databases and Payment API JSON feed.",
    )
    args = parser.parse_args()
    summary = run_pipeline(report_date=args.date, force_seed=args.force_seed)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
