"""Load layer: Publish transformed daily sales report to Google Sheets (or local CSV/JSON fallback)."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

from .config import PipelineConfig

SHEETS_SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]


def _write_csv(path: Path, headers: list[str], rows: list[list[Any]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)


def _upsert_kpi_worksheet(spreadsheet: Any, title: str, headers: list[str], row: list[Any], report_date: str) -> None:
    try:
        ws = spreadsheet.worksheet(title)
    except Exception:
        ws = spreadsheet.add_worksheet(title=title, rows=200, cols=len(headers) + 2)
        ws.append_row(headers, value_input_option="USER_ENTERED")

    existing = ws.get_all_values()
    if not existing:
        ws.append_row(headers, value_input_option="USER_ENTERED")
        ws.append_row(row, value_input_option="USER_ENTERED")
        return

    # Idempotent upsert by report_date in column A
    for idx, existing_row in enumerate(existing[1:], start=2):
        if existing_row and existing_row[0] == report_date:
            ws.update(f"A{idx}", [row], value_input_option="USER_ENTERED")
            return
    ws.append_row(row, value_input_option="USER_ENTERED")


def _replace_worksheet(spreadsheet: Any, title: str, headers: list[str], rows: list[list[Any]]) -> None:
    try:
        ws = spreadsheet.worksheet(title)
        ws.clear()
    except Exception:
        ws = spreadsheet.add_worksheet(title=title, rows=max(len(rows) + 10, 50), cols=len(headers) + 2)

    payload = [headers] + rows
    ws.update("A1", payload, value_input_option="USER_ENTERED")


def save_to_google_sheets(
    config: PipelineConfig,
    report_date: str,
    report_json_path: str,
) -> dict[str, Any]:
    """Save KPIs, segment breakdown, and ML anomalies to Google Sheets or local export."""
    report = json.loads(Path(report_json_path).read_text(encoding="utf-8"))
    kpis: dict[str, Any] = report["kpis"]
    segments: list[dict[str, Any]] = report["segment_region_breakdown"]
    anomalies: list[dict[str, Any]] = report["anomalies"]

    kpi_headers = list(kpis.keys())
    kpi_row = [kpis[h] for h in kpi_headers]

    seg_headers = ["report_date", "segment", "region", "orders", "gross_sales", "realized_revenue", "net_revenue"]
    seg_rows = [
        [report_date, r["segment"], r["region"], r["orders"], r["gross_sales"], r["realized_revenue"], r["net_revenue"]]
        for r in segments
    ]

    anom_headers = [
        "report_date",
        "order_id",
        "customer_id",
        "segment",
        "region",
        "primary_category",
        "gross_amount",
        "discount_amount",
        "discount_rate",
        "payment_status",
        "anomaly_score",
    ]
    anom_rows = [
        [
            report_date,
            r["order_id"],
            r["customer_id"],
            r["segment"],
            r["region"],
            r["primary_category"],
            r["gross_amount"],
            r["discount_amount"],
            r["discount_rate"],
            r["payment_status"],
            r["anomaly_score"],
        ]
        for r in anomalies
    ]

    # Always write a local archive snapshot for auditability
    export_dir = config.output_dir / "sheets_export" / report_date
    export_dir.mkdir(parents=True, exist_ok=True)
    _write_csv(export_dir / "daily_kpis.csv", kpi_headers, [kpi_row])
    _write_csv(export_dir / "segment_breakdown.csv", seg_headers, seg_rows)
    _write_csv(export_dir / "anomalies.csv", anom_headers, anom_rows)
    (export_dir / "sheets_payload.json").write_text(json.dumps(report, indent=2), encoding="utf-8")

    has_creds = (
        config.google_sheets_credentials_path is not None
        and config.google_sheets_credentials_path.exists()
        and bool(config.google_sheets_spreadsheet_id)
    )

    if has_creds:
        import gspread
        from google.oauth2.service_account import Credentials

        creds = Credentials.from_service_account_file(
            str(config.google_sheets_credentials_path),
            scopes=SHEETS_SCOPES,
        )
        client = gspread.authorize(creds)
        spreadsheet = client.open_by_key(str(config.google_sheets_spreadsheet_id))
        prefix = config.google_sheets_worksheet_prefix

        _upsert_kpi_worksheet(spreadsheet, f"{prefix}_kpis", kpi_headers, kpi_row, report_date)
        _replace_worksheet(spreadsheet, f"{prefix}_segments_{report_date}", seg_headers, seg_rows)
        _replace_worksheet(spreadsheet, f"{prefix}_anomalies_{report_date}", anom_headers, anom_rows)

        return {
            "mode": "google_sheets",
            "spreadsheet_id": config.google_sheets_spreadsheet_id,
            "spreadsheet_url": f"https://docs.google.com/spreadsheets/d/{config.google_sheets_spreadsheet_id}",
            "local_archive_dir": str(export_dir),
            "kpis_rows": 1,
            "segment_rows": len(seg_rows),
            "anomaly_rows": len(anom_rows),
        }

    return {
        "mode": "local_export",
        "reason": "Google Sheets credentials or spreadsheet ID not configured; exported CSV/JSON locally.",
        "local_archive_dir": str(export_dir),
        "kpis_rows": 1,
        "segment_rows": len(seg_rows),
        "anomaly_rows": len(anom_rows),
    }
