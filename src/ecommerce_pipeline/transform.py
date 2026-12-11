"""Transform & ML layer: Pandas/NumPy reconciliation and Scikit-Learn analytics."""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.linear_model import Ridge
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

from .config import PipelineConfig


def _load_json_df(path: str | Path) -> pd.DataFrame:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    return pd.DataFrame(data)


def _add_anomaly_scores(df: pd.DataFrame) -> pd.DataFrame:
    """Flag anomalous orders using StandardScaler + IsolationForest."""
    result = df.copy()
    if len(result) < 10:
        result["anomaly_score"] = 0.0
        result["is_anomaly"] = False
        return result

    feature_cols = [
        "gross_amount",
        "discount_amount",
        "discount_rate",
        "total_units",
        "processing_fee",
    ]
    X = result[feature_cols].fillna(0.0).to_numpy(dtype=float)

    model = Pipeline(
        steps=[
            ("scaler", StandardScaler()),
            ("detector", IsolationForest(contamination=0.03, random_state=42)),
        ]
    )
    model.fit(X)
    preds = model.predict(X)
    scores = model.decision_function(X)

    result["anomaly_score"] = np.round(scores, 4)
    result["is_anomaly"] = preds == -1
    return result


def _forecast_revenue(
    daily_df: pd.DataFrame,
    report_date: str,
) -> tuple[float, float]:
    """Forecast report-day expected revenue and next-day revenue using Ridge."""
    if daily_df.empty:
        return 0.0, 0.0

    ordered = daily_df.sort_values("order_date").reset_index(drop=True)
    dates = pd.to_datetime(ordered["order_date"])
    ordered["day_index"] = np.arange(len(ordered), dtype=float)
    dow = dates.dt.day_of_week.to_numpy(dtype=float)
    ordered["dow_sin"] = np.sin(2.0 * np.pi * dow / 7.0)
    ordered["dow_cos"] = np.cos(2.0 * np.pi * dow / 7.0)
    ordered["rolling_3d_lag"] = (
        ordered["net_revenue"].shift(1).rolling(3, min_periods=1).mean().fillna(ordered["net_revenue"].mean())
    )

    feature_cols = ["day_index", "dow_sin", "dow_cos", "rolling_3d_lag"]
    hist_mask = ordered["order_date"] < report_date
    today_mask = ordered["order_date"] == report_date

    # Predict report_date using prior days to measure forecast variance
    if hist_mask.sum() >= 5 and today_mask.any():
        eval_model = Pipeline(
            steps=[("scaler", StandardScaler()), ("ridge", Ridge(alpha=1.0))]
        )
        eval_model.fit(
            ordered.loc[hist_mask, feature_cols],
            ordered.loc[hist_mask, "net_revenue"],
        )
        predicted_today = float(
            max(eval_model.predict(ordered.loc[today_mask, feature_cols])[0], 0.0)
        )
    else:
        predicted_today = float(ordered["net_revenue"].mean())

    # Refit on full window up to report_date to forecast tomorrow (report_date + 1)
    if len(ordered) >= 5:
        full_model = Pipeline(
            steps=[("scaler", StandardScaler()), ("ridge", Ridge(alpha=1.0))]
        )
        full_model.fit(ordered[feature_cols], ordered["net_revenue"])
        next_day = date.fromisoformat(report_date) + timedelta(days=1)
        next_dow = float(next_day.weekday())
        next_features = pd.DataFrame(
            [
                {
                    "day_index": float(len(ordered)),
                    "dow_sin": float(np.sin(2.0 * np.pi * next_dow / 7.0)),
                    "dow_cos": float(np.cos(2.0 * np.pi * next_dow / 7.0)),
                    "rolling_3d_lag": float(ordered["net_revenue"].tail(3).mean()),
                }
            ]
        )
        next_day_forecast = float(max(full_model.predict(next_features)[0], 0.0))
    else:
        next_day_forecast = float(ordered["net_revenue"].mean())

    return round(predicted_today, 2), round(next_day_forecast, 2)


def transform_and_analyze(
    config: PipelineConfig,
    report_date: str,
    customers_path: str,
    orders_path: str,
    payments_path: str,
) -> dict[str, Any]:
    """Merge all 3 sources, compute KPIs, run ML models, and save report artifacts."""
    customers_df = _load_json_df(customers_path)
    orders_df = _load_json_df(orders_path)
    payments_df = _load_json_df(payments_path)

    if orders_df.empty:
        raise ValueError(f"No orders found in window ending on {report_date}.")

    if not payments_df.empty:
        payments_df = (
            payments_df.sort_values("settled_at")
            .drop_duplicates(subset=["order_id"], keep="last")
        )
    else:
        payments_df = pd.DataFrame(
            columns=[
                "payment_id",
                "order_id",
                "payment_method",
                "payment_status",
                "paid_amount",
                "processing_fee",
                "settled_at",
            ]
        )

    merged = (
        orders_df.merge(customers_df, on="customer_id", how="left")
        .merge(payments_df, on="order_id", how="left")
    )

    merged["payment_method"] = merged["payment_method"].fillna("unknown")
    merged["payment_status"] = merged["payment_status"].fillna("missing")
    merged["paid_amount"] = pd.to_numeric(merged["paid_amount"], errors="coerce").fillna(0.0)
    merged["processing_fee"] = pd.to_numeric(merged["processing_fee"], errors="coerce").fillna(0.0)
    merged["gross_amount"] = pd.to_numeric(merged["gross_amount"], errors="coerce").fillna(0.0)
    merged["discount_amount"] = pd.to_numeric(merged["discount_amount"], errors="coerce").fillna(0.0)
    merged["total_units"] = pd.to_numeric(merged["total_units"], errors="coerce").fillna(1)

    merged["expected_net_amount"] = np.maximum(
        merged["gross_amount"] - merged["discount_amount"], 0.0
    ).round(2)
    merged["realized_revenue"] = np.where(
        merged["payment_status"] == "settled", merged["paid_amount"], 0.0
    ).round(2)
    merged["net_revenue"] = (merged["realized_revenue"] - merged["processing_fee"]).round(2)
    merged["discount_rate"] = np.where(
        merged["gross_amount"] > 0,
        merged["discount_amount"] / merged["gross_amount"],
        0.0,
    ).round(4)
    merged["reconciliation_gap"] = np.where(
        merged["order_status"] == "completed",
        merged["expected_net_amount"] - merged["paid_amount"],
        0.0,
    ).round(2)

    # ML Model 1: Anomaly detection across 30-day window
    scored_df = _add_anomaly_scores(merged)

    # Daily historical summary for Ridge forecasting
    daily_history = (
        scored_df.groupby("order_date", as_index=False)
        .agg(
            orders=("order_id", "count"),
            gross_sales=("gross_amount", "sum"),
            realized_revenue=("realized_revenue", "sum"),
            net_revenue=("net_revenue", "sum"),
        )
    )
    predicted_today, next_day_forecast = _forecast_revenue(daily_history, report_date)

    # Filter report_date slice for today's executive report
    today_df = scored_df[scored_df["order_date"] == report_date].copy()
    total_orders = int(len(today_df))
    completed_orders = int((today_df["order_status"] == "completed").sum())
    cancelled_orders = int((today_df["order_status"] == "cancelled").sum())
    returned_orders = int((today_df["order_status"] == "returned").sum())
    settled_payments = int((today_df["payment_status"] == "settled").sum())

    payment_success_rate = (
        round((settled_payments / total_orders) * 100.0, 2) if total_orders > 0 else 0.0
    )
    gross_sales = round(float(today_df["gross_amount"].sum()), 2)
    total_discounts = round(float(today_df["discount_amount"].sum()), 2)
    realized_revenue = round(float(today_df["realized_revenue"].sum()), 2)
    processing_fees = round(float(today_df["processing_fee"].sum()), 2)
    net_revenue = round(float(today_df["net_revenue"].sum()), 2)
    avg_order_value = (
        round(float(today_df.loc[today_df["payment_status"] == "settled", "realized_revenue"].mean()), 2)
        if settled_payments > 0
        else 0.0
    )
    reconciliation_gap = round(float(today_df["reconciliation_gap"].sum()), 2)
    anomalies_df = today_df[today_df["is_anomaly"]].sort_values("anomaly_score")

    forecast_variance_pct = (
        round(((net_revenue - predicted_today) / predicted_today) * 100.0, 2)
        if predicted_today > 0
        else 0.0
    )

    kpis = {
        "report_date": report_date,
        "total_orders": total_orders,
        "completed_orders": completed_orders,
        "cancelled_orders": cancelled_orders,
        "returned_orders": returned_orders,
        "settled_payments": settled_payments,
        "payment_success_rate_pct": payment_success_rate,
        "gross_sales": gross_sales,
        "total_discounts": total_discounts,
        "realized_revenue": realized_revenue,
        "processing_fees": processing_fees,
        "net_revenue": net_revenue,
        "avg_order_value": avg_order_value,
        "reconciliation_gap": reconciliation_gap,
        "anomalies_flagged": int(len(anomalies_df)),
        "predicted_today_revenue": predicted_today,
        "forecast_variance_pct": forecast_variance_pct,
        "next_day_forecast_revenue": next_day_forecast,
    }

    segment_breakdown = (
        today_df.groupby(["segment", "region"], dropna=False, as_index=False)
        .agg(
            orders=("order_id", "count"),
            gross_sales=("gross_amount", "sum"),
            realized_revenue=("realized_revenue", "sum"),
            net_revenue=("net_revenue", "sum"),
        )
        .sort_values("net_revenue", ascending=False)
    )
    for col in ("gross_sales", "realized_revenue", "net_revenue"):
        segment_breakdown[col] = segment_breakdown[col].round(2)

    category_breakdown = (
        today_df.groupby(["primary_category", "payment_method"], dropna=False, as_index=False)
        .agg(
            orders=("order_id", "count"),
            units=("total_units", "sum"),
            realized_revenue=("realized_revenue", "sum"),
        )
        .sort_values("realized_revenue", ascending=False)
    )
    category_breakdown["realized_revenue"] = category_breakdown["realized_revenue"].round(2)

    anomaly_cols = [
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
    anomalies_records = anomalies_df[anomaly_cols].to_dict(orient="records")

    staging = config.staging_dir(report_date)
    csv_report_path = staging / f"daily_sales_report_{report_date}.csv"
    today_df.to_csv(csv_report_path, index=False)

    payload = {
        "kpis": kpis,
        "segment_region_breakdown": segment_breakdown.to_dict(orient="records"),
        "category_payment_breakdown": category_breakdown.to_dict(orient="records"),
        "anomalies": anomalies_records,
        "csv_report_path": str(csv_report_path),
    }
    report_json_path = staging / "transformed_report.json"
    report_json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    return {
        "report_json_path": str(report_json_path),
        "csv_report_path": str(csv_report_path),
        "kpis": kpis,
    }
