"""Automated unit and integration tests for the daily e-commerce sales pipeline."""

from __future__ import annotations

import email
import importlib
import json
import sys
import types
from pathlib import Path

import pandas as pd
import pytest

from ecommerce_pipeline.config import PipelineConfig
from ecommerce_pipeline.db_init import ensure_demo_sources
from ecommerce_pipeline.email_notifier import send_manager_email
from ecommerce_pipeline.extract import (
    _validate_payment_records,
    extract_customers,
    extract_orders,
    extract_payments,
)
from ecommerce_pipeline.pipeline import run_pipeline
from ecommerce_pipeline.sheets_loader import save_to_google_sheets
from ecommerce_pipeline.transform import transform_and_analyze

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture()
def isolated_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Point pipeline directories and DB paths to a clean temporary workspace."""
    data_dir = tmp_path / "data"
    output_dir = tmp_path / "output"
    monkeypatch.setenv("DATA_DIR", str(data_dir))
    monkeypatch.setenv("OUTPUT_DIR", str(output_dir))
    monkeypatch.setenv("CUSTOMER_DB_PATH", str(data_dir / "customers.db"))
    monkeypatch.setenv("ORDER_DB_PATH", str(data_dir / "orders.db"))
    monkeypatch.setenv("PAYMENT_API_URL", "")
    monkeypatch.setenv("GOOGLE_SHEETS_CREDENTIALS_PATH", "")
    monkeypatch.setenv("GOOGLE_SHEETS_SPREADSHEET_ID", "")
    monkeypatch.setenv("SMTP_HOST", "")
    return tmp_path


def test_seed_and_extract_all_sources(isolated_env: Path) -> None:
    report_date = "2026-12-11"
    cfg = PipelineConfig.from_env()

    init_res = ensure_demo_sources(cfg, reference_date=report_date, force=True)
    assert init_res["status"] == "seeded"
    assert int(init_res["customers_count"]) == 30
    assert int(init_res["orders_count"]) > 300

    # Calling again without force should be idempotent
    second_init = ensure_demo_sources(cfg, reference_date=report_date, force=False)
    assert second_init["status"] == "already_initialized"

    c_path = Path(extract_customers(cfg, report_date))
    o_path = Path(extract_orders(cfg, report_date))
    p_path = Path(extract_payments(cfg, report_date))

    assert c_path.exists()
    assert o_path.exists()
    assert p_path.exists()

    orders = json.loads(o_path.read_text(encoding="utf-8"))
    assert len(orders) > 300
    assert {"order_id", "customer_order_seq", "primary_category", "total_units"}.issubset(
        orders[0].keys()
    )


def test_payment_validation_rejects_missing_fields() -> None:
    with pytest.raises(ValueError, match="missing required fields"):
        _validate_payment_records([{"payment_id": "PAY-1", "order_id": "ORD-1"}])


def test_transform_ml_kpis_anomalies_and_forecast(isolated_env: Path) -> None:
    report_date = "2026-12-11"
    cfg = PipelineConfig.from_env()
    ensure_demo_sources(cfg, reference_date=report_date, force=True)

    c_path = extract_customers(cfg, report_date)
    o_path = extract_orders(cfg, report_date)
    p_path = extract_payments(cfg, report_date)

    res = transform_and_analyze(cfg, report_date, c_path, o_path, p_path)
    kpis = res["kpis"]

    assert kpis["report_date"] == report_date
    assert kpis["total_orders"] > 0
    assert kpis["net_revenue"] > 0
    assert kpis["predicted_today_revenue"] > 0
    assert kpis["next_day_forecast_revenue"] > 0
    assert kpis["anomalies_flagged"] >= 1

    report_payload = json.loads(Path(res["report_json_path"]).read_text(encoding="utf-8"))
    flagged_ids = {row["order_id"] for row in report_payload["anomalies"]}
    # Intentional outlier order injected on report_date should be detected by IsolationForest
    assert any(row["gross_amount"] >= 2850.0 for row in report_payload["anomalies"])
    assert len(flagged_ids) == kpis["anomalies_flagged"]

    csv_df = pd.read_csv(res["csv_report_path"])
    assert len(csv_df) == kpis["total_orders"]


def test_sheets_local_export_and_email_preview(isolated_env: Path) -> None:
    report_date = "2026-12-11"
    summary = run_pipeline(report_date=report_date, force_seed=True)

    sheets = summary["sheets"]
    assert sheets["mode"] == "local_export"
    archive_dir = Path(sheets["local_archive_dir"])
    assert (archive_dir / "daily_kpis.csv").exists()
    assert (archive_dir / "segment_breakdown.csv").exists()
    assert (archive_dir / "anomalies.csv").exists()

    email_res = summary["email"]
    assert email_res["mode"] == "local_preview"
    html_path = Path(email_res["html_preview_path"])
    eml_path = Path(email_res["eml_preview_path"])
    assert html_path.exists()
    assert eml_path.exists()

    parsed_msg = email.message_from_bytes(eml_path.read_bytes())
    attachments = [
        part.get_filename()
        for part in parsed_msg.walk()
        if part.get_content_disposition() == "attachment"
    ]
    assert f"daily_sales_report_{report_date}.csv" in attachments


def test_airflow_dag_definition_and_schedule(monkeypatch: pytest.MonkeyPatch) -> None:
    """Validate Airflow 3.0 DAG structure and 9 AM schedule using a lightweight SDK stub."""
    captured_dag_meta: dict[str, object] = {}
    parsed_tasks: list[str] = []

    def fake_dag(**kwargs):
        captured_dag_meta.update(kwargs)

        def decorator(fn):
            return fn

        return decorator

    def fake_task(fn=None, **_kwargs):
        def wrapper(func):
            def task_call(*_args, **_kw):
                parsed_tasks.append(func.__name__)
                return {"report_json_path": "stub.json"}

            return task_call

        if fn is None:
            return wrapper
        return wrapper(fn)

    airflow_mod = types.ModuleType("airflow")
    sdk_mod = types.ModuleType("airflow.sdk")
    sdk_mod.dag = fake_dag
    sdk_mod.task = fake_task
    airflow_mod.sdk = sdk_mod

    monkeypatch.setitem(sys.modules, "airflow", airflow_mod)
    monkeypatch.setitem(sys.modules, "airflow.sdk", sdk_mod)
    if str(REPO_ROOT / "dags") not in sys.path:
        monkeypatch.syspath_prepend(str(REPO_ROOT / "dags"))

    if "daily_sales_report_dag" in sys.modules:
        importlib.reload(sys.modules["daily_sales_report_dag"])
    else:
        importlib.import_module("daily_sales_report_dag")

    assert captured_dag_meta["dag_id"] == "daily_sales_report"
    assert captured_dag_meta["schedule"] == "0 9 * * *"
    assert captured_dag_meta["catchup"] is False
    assert parsed_tasks == [
        "prepare_sources",
        "extract_customer_data",
        "extract_order_data",
        "extract_payment_data",
        "transform_and_score",
        "save_report_to_sheets",
        "email_report_to_manager",
    ]
