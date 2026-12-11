"""Notify layer: Render and email daily executive sales report to the manager."""

from __future__ import annotations

import html
import json
import smtplib
from email.message import EmailMessage
from pathlib import Path
from typing import Any

from .config import PipelineConfig


def _render_html_report(
    kpis: dict[str, Any],
    segments: list[dict[str, Any]],
    anomalies: list[dict[str, Any]],
    sheets_target: str,
) -> str:
    seg_rows_html = "".join(
        f"<tr>"
        f"<td>{html.escape(str(r['segment']))}</td>"
        f"<td>{html.escape(str(r['region']))}</td>"
        f"<td>{r['orders']}</td>"
        f"<td>${r['gross_sales']:,.2f}</td>"
        f"<td>${r['net_revenue']:,.2f}</td>"
        f"</tr>"
        for r in segments[:8]
    )

    anom_rows_html = (
        "".join(
            f"<tr>"
            f"<td>{html.escape(str(r['order_id']))}</td>"
            f"<td>{html.escape(str(r['segment']))}</td>"
            f"<td>${r['gross_amount']:,.2f}</td>"
            f"<td>${r['discount_amount']:,.2f} ({r['discount_rate'] * 100:.1f}%)</td>"
            f"<td>{r['anomaly_score']:.4f}</td>"
            f"</tr>"
            for r in anomalies
        )
        if anomalies
        else "<tr><td colspan='5'>No anomalies detected today.</td></tr>"
    )

    return f"""<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8" />
  <style>
    body {{ font-family: Arial, sans-serif; color: #1f2937; margin: 24px; }}
    h1 {{ color: #111827; font-size: 20px; }}
    h2 {{ color: #374151; font-size: 16px; margin-top: 24px; }}
    .kpi-grid {{ display: table; width: 100%; border-collapse: collapse; margin-top: 12px; }}
    .kpi-card {{ display: table-cell; border: 1px solid #e5e7eb; padding: 12px; background: #f9fafb; }}
    .kpi-label {{ font-size: 12px; color: #6b7280; }}
    .kpi-val {{ font-size: 18px; font-weight: bold; color: #111827; }}
    table.data {{ border-collapse: collapse; width: 100%; margin-top: 8px; font-size: 13px; }}
    table.data th, table.data td {{ border: 1px solid #d1d5db; padding: 8px; text-align: left; }}
    table.data th {{ background: #f3f4f6; }}
  </style>
</head>
<body>
  <h1>Daily E-Commerce Sales Report &mdash; {html.escape(str(kpis['report_date']))}</h1>
  <p>Automated pipeline summary (Customer DB + Order DB + Payment API).</p>

  <div class="kpi-grid">
    <div class="kpi-card">
      <div class="kpi-label">Net Revenue</div>
      <div class="kpi-val">${kpis['net_revenue']:,.2f}</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Total Orders</div>
      <div class="kpi-val">{kpis['total_orders']} ({kpis['payment_success_rate_pct']}% settled)</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Avg Order Value</div>
      <div class="kpi-val">${kpis['avg_order_value']:,.2f}</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Next-Day ML Forecast</div>
      <div class="kpi-val">${kpis['next_day_forecast_revenue']:,.2f}</div>
    </div>
  </div>

  <h2>ML Forecast vs. Actuals</h2>
  <ul>
    <li><strong>Predicted Today:</strong> ${kpis['predicted_today_revenue']:,.2f}</li>
    <li><strong>Variance vs. Forecast:</strong> {kpis['forecast_variance_pct']:+.2f}%</li>
    <li><strong>Reconciliation Gap:</strong> ${kpis['reconciliation_gap']:,.2f}</li>
  </ul>

  <h2>Top Segment &amp; Region Breakdown</h2>
  <table class="data">
    <thead>
      <tr><th>Segment</th><th>Region</th><th>Orders</th><th>Gross Sales</th><th>Net Revenue</th></tr>
    </thead>
    <tbody>{seg_rows_html}</tbody>
  </table>

  <h2>ML Anomaly Alerts (IsolationForest)</h2>
  <table class="data">
    <thead>
      <tr><th>Order ID</th><th>Segment</th><th>Gross</th><th>Discount</th><th>Score</th></tr>
    </thead>
    <tbody>{anom_rows_html}</tbody>
  </table>

  <p style="margin-top:20px; font-size:12px; color:#6b7280;">
    Report destination: {html.escape(sheets_target)}
  </p>
</body>
</html>
"""


def send_manager_email(
    config: PipelineConfig,
    report_date: str,
    report_json_path: str,
    sheets_result: dict[str, Any],
) -> dict[str, Any]:
    """Compose and send (or locally preview) the manager's daily sales report."""
    report = json.loads(Path(report_json_path).read_text(encoding="utf-8"))
    kpis = report["kpis"]
    segments = report["segment_region_breakdown"]
    anomalies = report["anomalies"]
    csv_path = Path(report["csv_report_path"])

    sheets_target = (
        sheets_result.get("spreadsheet_url")
        or sheets_result.get("local_archive_dir")
        or "local_export"
    )

    subject = (
        f"[Daily Sales Report] {report_date} | "
        f"Net: ${kpis['net_revenue']:,.2f} | Orders: {kpis['total_orders']} | "
        f"Anomalies: {kpis['anomalies_flagged']}"
    )
    plain_text = (
        f"Daily E-Commerce Sales Report - {report_date}\n"
        f"Total Orders: {kpis['total_orders']} (Settled: {kpis['settled_payments']}, "
        f"Success Rate: {kpis['payment_success_rate_pct']}%)\n"
        f"Gross Sales: ${kpis['gross_sales']:,.2f}\n"
        f"Realized Revenue: ${kpis['realized_revenue']:,.2f}\n"
        f"Processing Fees: ${kpis['processing_fees']:,.2f}\n"
        f"Net Revenue: ${kpis['net_revenue']:,.2f}\n"
        f"Avg Order Value: ${kpis['avg_order_value']:,.2f}\n"
        f"Predicted Today (Ridge ML): ${kpis['predicted_today_revenue']:,.2f} "
        f"(Variance: {kpis['forecast_variance_pct']:+.2f}%)\n"
        f"Next-Day Forecast: ${kpis['next_day_forecast_revenue']:,.2f}\n"
        f"Anomalies Flagged: {kpis['anomalies_flagged']}\n"
        f"Report Location: {sheets_target}\n"
    )
    html_body = _render_html_report(kpis, segments, anomalies, str(sheets_target))

    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = config.email_from
    msg["To"] = config.manager_email
    msg.set_content(plain_text)
    msg.add_alternative(html_body, subtype="html")

    if csv_path.exists():
        msg.add_attachment(
            csv_path.read_bytes(),
            maintype="text",
            subtype="csv",
            filename=csv_path.name,
        )

    email_dir = config.output_dir / "emails"
    email_dir.mkdir(parents=True, exist_ok=True)
    html_preview_path = email_dir / f"sales_report_{report_date}.html"
    eml_preview_path = email_dir / f"sales_report_{report_date}.eml"
    html_preview_path.write_text(html_body, encoding="utf-8")
    eml_preview_path.write_bytes(msg.as_bytes())

    if config.smtp_host:
        with smtplib.SMTP(config.smtp_host, config.smtp_port, timeout=20) as server:
            server.ehlo()
            if config.smtp_port == 587:
                server.starttls()
                server.ehlo()
            if config.smtp_user and config.smtp_password:
                server.login(config.smtp_user, config.smtp_password)
            server.send_message(msg)
        return {
            "mode": "smtp_sent",
            "recipient": config.manager_email,
            "subject": subject,
            "html_preview_path": str(html_preview_path),
            "eml_preview_path": str(eml_preview_path),
        }

    return {
        "mode": "local_preview",
        "reason": "SMTP_HOST not configured; saved HTML and EML preview locally.",
        "recipient": config.manager_email,
        "subject": subject,
        "html_preview_path": str(html_preview_path),
        "eml_preview_path": str(eml_preview_path),
    }
