"""Unit tests for RetailQ Data Quality (DQ) validation and quarantine partitioning."""

from __future__ import annotations

import unittest

from transformations.dq_rules import (
    partition_valid_and_quarantine,
    validate_inventory_row,
    validate_product_row,
    validate_transaction_row,
)


class TestProductDQRules(unittest.TestCase):
    def test_valid_product_passes(self) -> None:
        row = {
            "product_id": "PRD-1001",
            "product_name": "AeroSound Wireless Headphones",
            "category": "Electronics",
            "unit_price": 149.99,
        }
        is_valid, reasons = validate_product_row(row)
        self.assertTrue(is_valid)
        self.assertEqual(reasons, [])

    def test_catches_null_name_negative_price_and_invalid_category(self) -> None:
        rows = [
            {"product_id": "PRD-BAD-01", "product_name": None, "category": "Electronics", "unit_price": 59.99},
            {"product_id": "PRD-BAD-02", "product_name": "Faulty Cable", "category": "Electronics", "unit_price": -19.99},
            {"product_id": "PRD-BAD-03", "product_name": "Mystery Box", "category": "Unknown_Category", "unit_price": 25.0},
        ]
        valid, quarantine = partition_valid_and_quarantine(rows, validate_product_row)
        self.assertEqual(len(valid), 0)
        self.assertEqual(len(quarantine), 3)
        self.assertEqual(quarantine[0]["dq_failure_reason"], "NULL_PRODUCT_NAME")
        self.assertEqual(quarantine[1]["dq_failure_reason"], "NON_POSITIVE_UNIT_PRICE")
        self.assertEqual(quarantine[2]["dq_failure_reason"], "INVALID_CATEGORY")


class TestInventoryDQRules(unittest.TestCase):
    def test_valid_zero_stock_passes(self) -> None:
        row = {
            "inventory_id": "INV-2008",
            "product_id": "PRD-1007",
            "store_id": "STR-DAL-01",
            "stock_quantity": 0,
            "reorder_level": 15,
        }
        is_valid, reasons = validate_inventory_row(row)
        self.assertTrue(is_valid)
        self.assertEqual(reasons, [])

    def test_catches_null_fk_and_negative_stock(self) -> None:
        rows = [
            {"inventory_id": "INV-BAD-01", "product_id": None, "store_id": "STR-NYC-01", "stock_quantity": 10, "reorder_level": 5},
            {"inventory_id": "INV-BAD-02", "product_id": "PRD-1002", "store_id": "STR-CHI-01", "stock_quantity": -7, "reorder_level": 10},
            {"inventory_id": "INV-BAD-03", "product_id": "PRD-1003", "store_id": None, "stock_quantity": 15, "reorder_level": 10},
        ]
        valid, quarantine = partition_valid_and_quarantine(rows, validate_inventory_row)
        self.assertEqual(len(valid), 0)
        self.assertEqual(len(quarantine), 3)
        self.assertEqual(quarantine[0]["dq_failure_reason"], "NULL_PRODUCT_ID")
        self.assertEqual(quarantine[1]["dq_failure_reason"], "NEGATIVE_STOCK_QUANTITY")
        self.assertEqual(quarantine[2]["dq_failure_reason"], "NULL_STORE_ID")


class TestTransactionDQRules(unittest.TestCase):
    def test_deduplication_and_quarantine(self) -> None:
        rows = [
            {"transaction_id": "TXN-1", "product_id": "PRD-1001", "store_id": "STR-1", "quantity": 2, "unit_price": 10.0, "discount_amount": 1.0},
            {"transaction_id": "TXN-1", "product_id": "PRD-1001", "store_id": "STR-1", "quantity": 2, "unit_price": 10.0, "discount_amount": 1.0},
            {"transaction_id": "TXN-BAD", "product_id": None, "store_id": "STR-1", "quantity": -1, "unit_price": 10.0, "discount_amount": 0.0},
        ]
        valid, quarantine = partition_valid_and_quarantine(
            rows, validate_transaction_row, dedupe_key="transaction_id"
        )
        self.assertEqual(len(valid), 1)
        self.assertEqual(len(quarantine), 1)
        self.assertIn("NULL_PRODUCT_ID", quarantine[0]["dq_failure_reason"])
        self.assertIn("NON_POSITIVE_QUANTITY", quarantine[0]["dq_failure_reason"])


if __name__ == "__main__":
    unittest.main()
