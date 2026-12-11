"""Initialize and seed local demo sources (Customer DB, Order DB, Payment API feed)."""

from __future__ import annotations

import json
import random
import sqlite3
from datetime import date, datetime, timedelta
from pathlib import Path

from .config import PipelineConfig

SEGMENTS = ("VIP", "Returning", "New")
REGIONS = ("North", "South", "East", "West")
CATEGORIES = {
    "Electronics": [("SKU-EL-101", 129.99), ("SKU-EL-102", 249.50), ("SKU-EL-103", 59.00)],
    "Apparel": [("SKU-AP-201", 45.00), ("SKU-AP-202", 78.50), ("SKU-AP-203", 32.00)],
    "Home & Kitchen": [("SKU-HK-301", 89.00), ("SKU-HK-302", 145.00), ("SKU-HK-303", 38.50)],
    "Beauty": [("SKU-BT-401", 29.00), ("SKU-BT-402", 54.00), ("SKU-BT-403", 66.00)],
}
PAYMENT_METHODS = ("card", "upi", "wallet", "netbanking")


def _table_has_rows(db_path: Path, table_name: str) -> bool:
    if not db_path.exists():
        return False
    with sqlite3.connect(db_path) as conn:
        cursor = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name=?;",
            (table_name,),
        )
        if cursor.fetchone() is None:
            return False
        count = conn.execute(f"SELECT COUNT(*) FROM {table_name};").fetchone()[0]
        return count > 0


def ensure_demo_sources(
    config: PipelineConfig,
    reference_date: str | None = None,
    force: bool = False,
) -> dict[str, str]:
    """Create and seed demo Customer DB, Order DB, and Payment API JSON feed.

    Only seeds when a target source is missing/empty unless ``force=True``.
    """
    config.data_dir.mkdir(parents=True, exist_ok=True)
    ref_day = date.fromisoformat(reference_date) if reference_date else date.today()

    customers_ready = _table_has_rows(config.customer_db_path, "customers")
    orders_ready = _table_has_rows(config.order_db_path, "orders")
    payments_ready = config.payment_api_feed_path.exists()

    if not force and customers_ready and orders_ready and payments_ready:
        return {
            "status": "already_initialized",
            "customer_db": str(config.customer_db_path),
            "order_db": str(config.order_db_path),
            "payment_feed": str(config.payment_api_feed_path),
        }

    rng = random.Random(42)

    # 1. Seed Customer DB
    customer_schema = (config.sql_dir / "customer_schema.sql").read_text(encoding="utf-8")
    customers_rows: list[tuple[str, str, str, str, str, str]] = []
    for i in range(1, 31):
        cid = f"CUST-{i:03d}"
        segment = SEGMENTS[i % len(SEGMENTS)]
        region = REGIONS[(i * 3) % len(REGIONS)]
        signup = (ref_day - timedelta(days=rng.randint(15, 420))).isoformat()
        customers_rows.append(
            (cid, f"Customer {i:03d}", f"customer{i:03d}@example.com", segment, region, signup)
        )

    if force and config.customer_db_path.exists():
        config.customer_db_path.unlink()
    with sqlite3.connect(config.customer_db_path) as conn:
        conn.executescript(customer_schema)
        conn.executemany(
            "INSERT OR REPLACE INTO customers "
            "(customer_id, full_name, email, segment, region, signup_date) "
            "VALUES (?, ?, ?, ?, ?, ?);",
            customers_rows,
        )
        conn.commit()

    # 2. Seed Order DB (30 days ending on ref_day) + Payment API feed
    order_schema = (config.sql_dir / "order_schema.sql").read_text(encoding="utf-8")
    order_rows: list[tuple[str, str, str, str, float, float]] = []
    item_rows: list[tuple[str, str, str, str, int, float]] = []
    payment_records: list[dict[str, object]] = []

    order_seq = 1000
    item_seq = 1
    payment_seq = 5000

    for day_offset in range(29, -1, -1):
        current_day = ref_day - timedelta(days=day_offset)
        # Mild upward trend + weekday seasonality for realistic Ridge regression signal
        base_orders = 12 + (29 - day_offset) // 6 + (3 if current_day.weekday() in (4, 5) else 0)

        for idx in range(base_orders):
            order_seq += 1
            order_id = f"ORD-{order_seq}"
            customer_id = f"CUST-{rng.randint(1, 30):03d}"
            order_ts = datetime(
                current_day.year,
                current_day.month,
                current_day.day,
                rng.randint(8, 22),
                rng.randint(0, 59),
                rng.randint(0, 59),
            ).isoformat(sep=" ")

            n_items = rng.randint(1, 3)
            gross = 0.0
            for _ in range(n_items):
                item_seq += 1
                category = rng.choice(list(CATEGORIES.keys()))
                sku, unit_price = rng.choice(CATEGORIES[category])
                qty = rng.randint(1, 3)
                gross += qty * unit_price
                item_rows.append(
                    (f"ITEM-{item_seq}", order_id, sku, category, qty, unit_price)
                )

            gross = round(gross, 2)
            discount = round(gross * rng.choice([0.0, 0.0, 0.05, 0.10, 0.15]), 2)
            order_status = "completed"
            if rng.random() < 0.04:
                order_status = "cancelled"
            elif rng.random() < 0.04:
                order_status = "returned"

            # Inject an intentional high-value/high-discount anomaly on the report day
            if day_offset == 0 and idx == 0:
                gross = 2850.00
                discount = 950.00
                order_status = "completed"
                item_seq += 1
                item_rows.append(
                    (f"ITEM-{item_seq}", order_id, "SKU-EL-999", "Electronics", 10, 285.00)
                )

            order_rows.append(
                (order_id, customer_id, order_ts, order_status, gross, discount)
            )

            # Corresponding Payment API event
            payment_seq += 1
            net_due = round(max(gross - discount, 0.0), 2)
            method = rng.choice(PAYMENT_METHODS)
            if order_status == "cancelled":
                p_status = "failed"
                paid_amount = 0.0
                fee = 0.0
            elif order_status == "returned":
                p_status = "refunded"
                paid_amount = 0.0
                fee = round(net_due * 0.015, 2)
            else:
                p_status = "settled"
                paid_amount = net_due
                fee = round(paid_amount * (0.022 if method == "card" else 0.012), 2)

            payment_records.append(
                {
                    "payment_id": f"PAY-{payment_seq}",
                    "order_id": order_id,
                    "payment_method": method,
                    "payment_status": p_status,
                    "paid_amount": paid_amount,
                    "processing_fee": fee,
                    "settled_at": order_ts.replace(" ", "T") + "Z",
                }
            )

    if force and config.order_db_path.exists():
        config.order_db_path.unlink()
    with sqlite3.connect(config.order_db_path) as conn:
        conn.executescript(order_schema)
        conn.executemany(
            "INSERT OR REPLACE INTO orders "
            "(order_id, customer_id, order_timestamp, order_status, gross_amount, discount_amount) "
            "VALUES (?, ?, ?, ?, ?, ?);",
            order_rows,
        )
        conn.executemany(
            "INSERT OR REPLACE INTO order_items "
            "(order_item_id, order_id, sku, category, quantity, unit_price) "
            "VALUES (?, ?, ?, ?, ?, ?);",
            item_rows,
        )
        conn.commit()

    config.payment_api_feed_path.write_text(
        json.dumps({"transactions": payment_records}, indent=2),
        encoding="utf-8",
    )

    return {
        "status": "seeded",
        "reference_date": ref_day.isoformat(),
        "customers_count": str(len(customers_rows)),
        "orders_count": str(len(order_rows)),
        "payments_count": str(len(payment_records)),
    }
