"""Shared Data Quality (DQ) rule specifications and pure-Python Medallion helpers.

Keeps DQ thresholds, allowed categories, and validation logic in one place so
both Databricks pipelines (SDP / SQL) and local unit tests enforce identical rules.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

VALID_CATEGORIES: tuple[str, ...] = (
    "Electronics",
    "Apparel",
    "Home & Kitchen",
    "Footwear",
    "Beauty",
    "Sports",
)

# Spark SQL expectation predicates used by Lakeflow SDP & Databricks SQL
PRODUCT_DQ_EXPECTATIONS: dict[str, str] = {
    "valid_product_id": "product_id IS NOT NULL AND TRIM(product_id) <> ''",
    "valid_product_name": "product_name IS NOT NULL AND TRIM(product_name) <> ''",
    "valid_unit_price": "unit_price IS NOT NULL AND unit_price > 0",
    "valid_category": (
        "category IN ('Electronics', 'Apparel', 'Home & Kitchen', 'Footwear', 'Beauty', 'Sports')"
    ),
}

INVENTORY_DQ_EXPECTATIONS: dict[str, str] = {
    "valid_inventory_id": "inventory_id IS NOT NULL AND TRIM(inventory_id) <> ''",
    "valid_product_id": "product_id IS NOT NULL AND TRIM(product_id) <> ''",
    "valid_store_id": "store_id IS NOT NULL AND TRIM(store_id) <> ''",
    "non_negative_stock": "stock_quantity IS NOT NULL AND stock_quantity >= 0",
    "non_negative_reorder": "reorder_level IS NOT NULL AND reorder_level >= 0",
}

TRANSACTION_DQ_EXPECTATIONS: dict[str, str] = {
    "valid_transaction_id": "transaction_id IS NOT NULL AND TRIM(transaction_id) <> ''",
    "valid_product_id": "product_id IS NOT NULL AND TRIM(product_id) <> ''",
    "valid_store_id": "store_id IS NOT NULL AND TRIM(store_id) <> ''",
    "positive_quantity": "quantity IS NOT NULL AND quantity > 0",
    "positive_unit_price": "unit_price IS NOT NULL AND unit_price > 0",
    "non_negative_discount": "COALESCE(discount_amount, 0) >= 0",
}


def validate_product_row(row: dict[str, Any]) -> tuple[bool, list[str]]:
    """Validate a single `product_catalog` record against Silver DQ rules."""
    reasons: list[str] = []
    if not str(row.get("product_id") or "").strip():
        reasons.append("NULL_PRODUCT_ID")
    if not str(row.get("product_name") or "").strip():
        reasons.append("NULL_PRODUCT_NAME")
    price = row.get("unit_price")
    if price is None or float(price) <= 0:
        reasons.append("NON_POSITIVE_UNIT_PRICE")
    if row.get("category") not in VALID_CATEGORIES:
        reasons.append("INVALID_CATEGORY")
    return (len(reasons) == 0, reasons)


def validate_inventory_row(row: dict[str, Any]) -> tuple[bool, list[str]]:
    """Validate a single `inventory` record against Silver DQ rules."""
    reasons: list[str] = []
    if not str(row.get("inventory_id") or "").strip():
        reasons.append("NULL_INVENTORY_ID")
    if not str(row.get("product_id") or "").strip():
        reasons.append("NULL_PRODUCT_ID")
    if not str(row.get("store_id") or "").strip():
        reasons.append("NULL_STORE_ID")
    stock = row.get("stock_quantity")
    if stock is None or int(stock) < 0:
        reasons.append("NEGATIVE_STOCK_QUANTITY")
    reorder = row.get("reorder_level")
    if reorder is None or int(reorder) < 0:
        reasons.append("NEGATIVE_REORDER_LEVEL")
    return (len(reasons) == 0, reasons)


def validate_transaction_row(row: dict[str, Any]) -> tuple[bool, list[str]]:
    """Validate a single `transactions` record against Silver DQ rules."""
    reasons: list[str] = []
    if not str(row.get("transaction_id") or "").strip():
        reasons.append("NULL_TRANSACTION_ID")
    if not str(row.get("product_id") or "").strip():
        reasons.append("NULL_PRODUCT_ID")
    if not str(row.get("store_id") or "").strip():
        reasons.append("NULL_STORE_ID")
    qty = row.get("quantity")
    if qty is None or int(qty) <= 0:
        reasons.append("NON_POSITIVE_QUANTITY")
    price = row.get("unit_price")
    if price is None or float(price) <= 0:
        reasons.append("NON_POSITIVE_UNIT_PRICE")
    discount = float(row.get("discount_amount") or 0.0)
    if discount < 0:
        reasons.append("NEGATIVE_DISCOUNT")
    return (len(reasons) == 0, reasons)


def partition_valid_and_quarantine(
    rows: list[dict[str, Any]],
    validator,
    dedupe_key: str | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Split rows into `(valid_rows, quarantine_rows)` with optional deduplication."""
    valid: list[dict[str, Any]] = []
    quarantine: list[dict[str, Any]] = []
    seen_keys: set[Any] = set()

    for row in rows:
        is_valid, reasons = validator(row)
        if not is_valid:
            bad = dict(row)
            bad["dq_status"] = "QUARANTINED"
            bad["dq_failure_reason"] = ";".join(reasons)
            quarantine.append(bad)
            continue

        if dedupe_key is not None:
            key_val = row.get(dedupe_key)
            if key_val in seen_keys:
                continue
            seen_keys.add(key_val)

        clean = dict(row)
        clean["dq_status"] = "VALID"
        valid.append(clean)

    return valid, quarantine


def build_gold_star_schema(
    products: list[dict[str, Any]],
    inventory: list[dict[str, Any]],
    accounts: list[dict[str, Any]],
    opportunities: list[dict[str, Any]],
    transactions: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Reference Python implementation of Silver -> Gold Star Schema modeling.

    Produces `dim_product`, `dim_account`, `dim_date`, and `fact_sales` for
    local integration verification alongside the Spark/SQL Gold pipelines.
    """
    stock_by_product: dict[str, dict[str, Any]] = {}
    for inv in inventory:
        pid = inv["product_id"]
        entry = stock_by_product.setdefault(
            pid, {"total_stock_quantity": 0, "low_stock_locations": 0}
        )
        qty = int(inv["stock_quantity"])
        reorder = int(inv["reorder_level"])
        entry["total_stock_quantity"] += qty
        if qty <= reorder:
            entry["low_stock_locations"] += 1

    dim_product: list[dict[str, Any]] = []
    valid_product_ids: set[str] = set()
    for prod in products:
        pid = prod["product_id"]
        valid_product_ids.add(pid)
        inv_agg = stock_by_product.get(pid, {"total_stock_quantity": 0, "low_stock_locations": 0})
        dim_product.append(
            {
                "product_id": pid,
                "product_name": prod["product_name"],
                "category": prod["category"],
                "subcategory": prod.get("subcategory"),
                "brand": prod.get("brand"),
                "unit_price": float(prod["unit_price"]),
                "supplier_name": prod.get("supplier_name"),
                "is_active": bool(prod.get("is_active", True)),
                "total_stock_quantity": inv_agg["total_stock_quantity"],
                "has_low_stock_alert": inv_agg["low_stock_locations"] > 0,
            }
        )

    opp_by_account: dict[str, dict[str, Any]] = {}
    for opp in opportunities:
        aid = opp["AccountId"]
        entry = opp_by_account.setdefault(
            aid, {"opportunity_count": 0, "closed_won_amount": 0.0, "open_pipeline_amount": 0.0}
        )
        entry["opportunity_count"] += 1
        amount = float(opp.get("Amount") or 0.0)
        if opp.get("StageName") == "Closed Won":
            entry["closed_won_amount"] += amount
        else:
            entry["open_pipeline_amount"] += amount

    dim_account: list[dict[str, Any]] = []
    valid_account_ids: set[str] = set()
    for acc in accounts:
        aid = acc["Id"]
        valid_account_ids.add(aid)
        opp_agg = opp_by_account.get(
            aid, {"opportunity_count": 0, "closed_won_amount": 0.0, "open_pipeline_amount": 0.0}
        )
        dim_account.append(
            {
                "account_id": aid,
                "account_name": acc["Name"],
                "account_type": acc.get("Type"),
                "industry": acc.get("Industry"),
                "billing_city": acc.get("BillingCity"),
                "billing_state": acc.get("BillingState"),
                "billing_country": acc.get("BillingCountry"),
                "segment": acc.get("Segment"),
                "annual_revenue": float(acc.get("AnnualRevenue") or 0.0),
                "opportunity_count": opp_agg["opportunity_count"],
                "closed_won_amount": round(opp_agg["closed_won_amount"], 2),
                "open_pipeline_amount": round(opp_agg["open_pipeline_amount"], 2),
            }
        )

    dim_date_map: dict[int, dict[str, Any]] = {}
    fact_sales: list[dict[str, Any]] = []

    for txn in transactions:
        pid = txn["product_id"]
        aid = txn.get("account_id")
        if pid not in valid_product_ids or aid not in valid_account_ids:
            continue

        ts_raw = str(txn["transaction_ts"]).replace("Z", "+00:00")
        dt = datetime.fromisoformat(ts_raw)
        date_key = int(dt.strftime("%Y%m%d"))

        if date_key not in dim_date_map:
            dim_date_map[date_key] = {
                "date_key": date_key,
                "full_date": dt.strftime("%Y-%m-%d"),
                "year": dt.year,
                "quarter": (dt.month - 1) // 3 + 1,
                "month": dt.month,
                "month_name": dt.strftime("%B"),
                "day_of_week": dt.strftime("%A"),
                "is_weekend": dt.weekday() >= 5,
            }

        qty = int(txn["quantity"])
        unit_price = float(txn["unit_price"])
        discount = float(txn.get("discount_amount") or 0.0)
        gross_rev = round(qty * unit_price, 2)
        net_rev = round(max(gross_rev - discount, 0.0), 2)

        fact_sales.append(
            {
                "transaction_id": txn["transaction_id"],
                "date_key": date_key,
                "product_id": pid,
                "account_id": aid,
                "store_id": txn["store_id"],
                "channel": txn.get("channel", "Unknown"),
                "payment_method": txn.get("payment_method", "Unknown"),
                "quantity": qty,
                "unit_price": unit_price,
                "discount_amount": discount,
                "gross_revenue": gross_rev,
                "net_revenue": net_rev,
            }
        )

    dim_date = [dim_date_map[k] for k in sorted(dim_date_map)]
    return {
        "dim_product": dim_product,
        "dim_account": dim_account,
        "dim_date": dim_date,
        "fact_sales": fact_sales,
    }
