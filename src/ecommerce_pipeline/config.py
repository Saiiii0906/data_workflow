"""Configuration loader for the daily sales reporting pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _resolve_path(raw: str | None, default_rel: str) -> Path:
    value = raw.strip() if raw else default_rel
    path = Path(value)
    return path if path.is_absolute() else (PROJECT_ROOT / path).resolve()


@dataclass(frozen=True)
class PipelineConfig:
    """Centralized runtime settings loaded from environment variables."""

    project_root: Path
    sql_dir: Path
    data_dir: Path
    output_dir: Path
    customer_db_path: Path
    order_db_path: Path
    payment_api_feed_path: Path
    payment_api_url: str | None
    payment_api_token: str | None
    google_sheets_credentials_path: Path | None
    google_sheets_spreadsheet_id: str | None
    google_sheets_worksheet_prefix: str
    smtp_host: str | None
    smtp_port: int
    smtp_user: str | None
    smtp_password: str | None
    email_from: str
    manager_email: str
    timezone: str

    @classmethod
    def from_env(cls, env_file: Path | None = None) -> PipelineConfig:
        """Build configuration from `.env` and process environment."""
        load_dotenv(dotenv_path=env_file or (PROJECT_ROOT / ".env"), override=False)

        data_dir = _resolve_path(os.getenv("DATA_DIR"), "data")
        output_dir = _resolve_path(os.getenv("OUTPUT_DIR"), "output")
        creds_raw = os.getenv("GOOGLE_SHEETS_CREDENTIALS_PATH", "").strip()

        return cls(
            project_root=PROJECT_ROOT,
            sql_dir=PROJECT_ROOT / "sql",
            data_dir=data_dir,
            output_dir=output_dir,
            customer_db_path=_resolve_path(os.getenv("CUSTOMER_DB_PATH"), "data/customers.db"),
            order_db_path=_resolve_path(os.getenv("ORDER_DB_PATH"), "data/orders.db"),
            payment_api_feed_path=data_dir / "payment_api_feed.json",
            payment_api_url=os.getenv("PAYMENT_API_URL", "").strip() or None,
            payment_api_token=os.getenv("PAYMENT_API_TOKEN", "").strip() or None,
            google_sheets_credentials_path=(
                _resolve_path(creds_raw, creds_raw) if creds_raw else None
            ),
            google_sheets_spreadsheet_id=(
                os.getenv("GOOGLE_SHEETS_SPREADSHEET_ID", "").strip() or None
            ),
            google_sheets_worksheet_prefix=(
                os.getenv("GOOGLE_SHEETS_WORKSHEET_PREFIX", "daily_sales").strip()
                or "daily_sales"
            ),
            smtp_host=os.getenv("SMTP_HOST", "").strip() or None,
            smtp_port=int(os.getenv("SMTP_PORT", "587")),
            smtp_user=os.getenv("SMTP_USER", "").strip() or None,
            smtp_password=os.getenv("SMTP_PASSWORD", "").strip() or None,
            email_from=os.getenv("EMAIL_FROM", "analytics@ecommerce-demo.local").strip(),
            manager_email=os.getenv("MANAGER_EMAIL", "manager@ecommerce-demo.local").strip(),
            timezone=os.getenv("PIPELINE_TIMEZONE", "Asia/Kolkata").strip(),
        )

    def staging_dir(self, report_date: str) -> Path:
        """Return per-date staging directory, creating it if absent."""
        path = self.data_dir / "staging" / report_date
        path.mkdir(parents=True, exist_ok=True)
        return path
