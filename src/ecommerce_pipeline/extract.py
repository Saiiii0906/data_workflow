"""Extract layer: SQL extraction for Customer/Order DBs and REST client for Payment API."""

from __future__ import annotations

import json
import sqlite3
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .config import PipelineConfig

REQUIRED_PAYMENT_FIELDS = {
    "payment_id",
    "order_id",
    "payment_method",
    "payment_status",
    "paid_amount",
    "processing_fee",
    "settled_at",
}


def _build_retrying_session() -> requests.Session:
    retry = Retry(
        total=3,
        backoff_factor=0.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def extract_customers(config: PipelineConfig, report_date: str) -> str:
    """Query the Customer DB via SQL and persist staging JSON."""
    sql = (config.sql_dir / "extract_customers.sql").read_text(encoding="utf-8")
    with sqlite3.connect(config.customer_db_path) as conn:
        df = pd.read_sql_query(sql, conn, params={"report_date": report_date})

    out_path = config.staging_dir(report_date) / "customers.json"
    df.to_json(out_path, orient="records", indent=2)
    return str(out_path)


def extract_orders(
    config: PipelineConfig,
    report_date: str,
    lookback_days: int = 29,
) -> str:
    """Query the Order DB (with trailing lookback window for ML) via SQL."""
    ref_day = date.fromisoformat(report_date)
    window_start = (ref_day - timedelta(days=lookback_days)).isoformat()
    sql = (config.sql_dir / "extract_orders.sql").read_text(encoding="utf-8")

    with sqlite3.connect(config.order_db_path) as conn:
        df = pd.read_sql_query(
            sql,
            conn,
            params={"window_start": window_start, "report_date": report_date},
        )

    out_path = config.staging_dir(report_date) / "orders.json"
    df.to_json(out_path, orient="records", indent=2)
    return str(out_path)


def _validate_payment_records(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    validated: list[dict[str, Any]] = []
    for row in records:
        missing = REQUIRED_PAYMENT_FIELDS - set(row.keys())
        if missing:
            raise ValueError(f"Payment API record missing required fields: {sorted(missing)}")
        validated.append(row)
    return validated


def extract_payments(
    config: PipelineConfig,
    report_date: str,
    lookback_days: int = 29,
) -> str:
    """Fetch payment transactions from REST API or local JSON feed fallback."""
    ref_day = date.fromisoformat(report_date)
    window_start = (ref_day - timedelta(days=lookback_days)).isoformat()

    if config.payment_api_url:
        headers = {"Accept": "application/json"}
        if config.payment_api_token:
            headers["Authorization"] = f"Bearer {config.payment_api_token}"
        with _build_retrying_session() as session:
            response = session.get(
                config.payment_api_url,
                headers=headers,
                params={"start_date": window_start, "end_date": report_date},
                timeout=15,
            )
            response.raise_for_status()
            payload = response.json()
    else:
        if not config.payment_api_feed_path.exists():
            raise FileNotFoundError(
                f"Payment API feed not found at {config.payment_api_feed_path}. "
                "Run db_init.ensure_demo_sources() first or set PAYMENT_API_URL."
            )
        payload = json.loads(config.payment_api_feed_path.read_text(encoding="utf-8"))

    raw_records = payload["transactions"] if isinstance(payload, dict) else payload
    records = _validate_payment_records(raw_records)

    # Filter to [window_start, report_date]
    filtered = [
        r for r in records if window_start <= str(r["settled_at"])[:10] <= report_date
    ]

    out_path = config.staging_dir(report_date) / "payments.json"
    Path(out_path).write_text(json.dumps(filtered, indent=2), encoding="utf-8")
    return str(out_path)
