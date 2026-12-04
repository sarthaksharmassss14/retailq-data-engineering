"""End-to-end local Medallion transformation tests using RetailQ sample datasets."""

from __future__ import annotations

import unittest
from pathlib import Path

from ingestion.config import load_config
from ingestion.fallback_ingest_to_databricks import (
    SF_ACCOUNT_SPEC,
    SF_OPPORTUNITY_SPEC,
    extract_salesforce_object,
    extract_sample_transactions,
    run_ingestion,
)
from transformations.dq_rules import (
    build_gold_star_schema,
    partition_valid_and_quarantine,
    validate_inventory_row,
    validate_product_row,
    validate_transaction_row,
)

SAMPLE_PRODUCTS = [
    {"product_id": "PRD-1001", "product_name": "AeroSound Wireless Headphones", "category": "Electronics", "subcategory": "Audio", "brand": "SoundPeak", "unit_price": 149.99, "supplier_name": "TechDistro Global", "is_active": True},
    {"product_id": "PRD-1002", "product_name": "UltraView 27\" 4K Monitor", "category": "Electronics", "subcategory": "Monitors", "brand": "OptiCore", "unit_price": 379.00, "supplier_name": "TechDistro Global", "is_active": True},
    {"product_id": "PRD-1004", "product_name": "CloudStride Running Shoes", "category": "Footwear", "subcategory": "Running", "brand": "StrideLab", "unit_price": 129.00, "supplier_name": "AthleticSupply Co", "is_active": True},
    {"product_id": "PRD-1005", "product_name": "TrailBlaze Waterproof Boots", "category": "Footwear", "subcategory": "Outdoor", "brand": "PeakGear", "unit_price": 165.00, "supplier_name": "AthleticSupply Co", "is_active": True},
    {"product_id": "PRD-1006", "product_name": "Merino Everyday Crew Sweater", "category": "Apparel", "subcategory": "Knitwear", "brand": "NorthThread", "unit_price": 89.00, "supplier_name": "TextilesDirect", "is_active": True},
    {"product_id": "PRD-1009", "product_name": "BaristaPro Espresso Maker", "category": "Home & Kitchen", "subcategory": "Coffee & Tea", "brand": "BrewCraft", "unit_price": 299.00, "supplier_name": "HomeEssentials Ltd", "is_active": True},
    {"product_id": "PRD-1010", "product_name": "ChefMaster Cast Iron Dutch Oven", "category": "Home & Kitchen", "subcategory": "Cookware", "brand": "Hearthstone", "unit_price": 115.00, "supplier_name": "HomeEssentials Ltd", "is_active": True},
    {"product_id": "PRD-1011", "product_name": "PureAir HEPA Smart Purifier", "category": "Home & Kitchen", "subcategory": "Appliances", "brand": "CleanSpace", "unit_price": 189.99, "supplier_name": "HomeEssentials Ltd", "is_active": True},
    {"product_id": "PRD-1012", "product_name": "HydraGlow Vitamin C Serum", "category": "Beauty", "subcategory": "Skincare", "brand": "PureBotanics", "unit_price": 42.00, "supplier_name": "GlowWholesale", "is_active": True},
    {"product_id": "PRD-1013", "product_name": "VelvetMatte Lip Collection", "category": "Beauty", "subcategory": "Cosmetics", "brand": "PureBotanics", "unit_price": 34.00, "supplier_name": "GlowWholesale", "is_active": True},
    {"product_id": "PRD-1014", "product_name": "CarbonPro Pickleball Paddle", "category": "Sports", "subcategory": "Racquet Sports", "brand": "CourtEdge", "unit_price": 95.00, "supplier_name": "AthleticSupply Co", "is_active": True},
    {"product_id": "PRD-1015", "product_name": "Summit 40L Travel Backpack", "category": "Sports", "subcategory": "Travel Gear", "brand": "PeakGear", "unit_price": 135.00, "supplier_name": "AthleticSupply Co", "is_active": True},
    {"product_id": "PRD-BAD-01", "product_name": None, "category": "Electronics", "unit_price": 59.99},
]

SAMPLE_INVENTORY = [
    {"inventory_id": "INV-2001", "product_id": "PRD-1001", "store_id": "STR-NYC-01", "stock_quantity": 45, "reorder_level": 20},
    {"inventory_id": "INV-2002", "product_id": "PRD-1001", "store_id": "STR-LAX-01", "stock_quantity": 12, "reorder_level": 15},
    {"inventory_id": "INV-2005", "product_id": "PRD-1004", "store_id": "STR-LAX-01", "stock_quantity": 8, "reorder_level": 20},
    {"inventory_id": "INV-BAD-02", "product_id": "PRD-1002", "store_id": "STR-CHI-01", "stock_quantity": -7, "reorder_level": 10},
]


class TestMedallionPipelineLocal(unittest.TestCase):
    def test_dry_run_sample_ingestion(self) -> None:
        counts = run_ingestion(dry_run=True, skip_neon=True)
        self.assertEqual(counts["sf_account"], 8)
        self.assertEqual(counts["sf_opportunity"], 8)
        self.assertEqual(counts["transactions"], 18)

    def test_end_to_end_bronze_silver_gold_star_schema(self) -> None:
        cfg = load_config()
        raw_txns = extract_sample_transactions(Path("data/sample"))
        accounts = extract_salesforce_object(cfg, "Account", SF_ACCOUNT_SPEC)
        opportunities = extract_salesforce_object(cfg, "Opportunity", SF_OPPORTUNITY_SPEC)

        silver_prods, prod_q = partition_valid_and_quarantine(SAMPLE_PRODUCTS, validate_product_row)
        silver_inv, inv_q = partition_valid_and_quarantine(SAMPLE_INVENTORY, validate_inventory_row)
        silver_txns, txn_q = partition_valid_and_quarantine(
            raw_txns, validate_transaction_row, dedupe_key="transaction_id"
        )

        self.assertEqual(len(prod_q), 1)
        self.assertEqual(len(inv_q), 1)
        # 18 raw rows = 14 unique valid + 1 duplicate TXN-90009 + 3 invalid (TXN-BAD-01..03)
        self.assertEqual(len(silver_txns), 14)
        self.assertEqual(len(txn_q), 3)

        gold = build_gold_star_schema(
            products=silver_prods,
            inventory=silver_inv,
            accounts=accounts,
            opportunities=opportunities,
            transactions=silver_txns,
        )

        self.assertEqual(len(gold["fact_sales"]), 14)
        self.assertEqual(len(gold["dim_product"]), len(silver_prods))
        self.assertEqual(len(gold["dim_account"]), 8)
        self.assertGreaterEqual(len(gold["dim_date"]), 10)

        # Verify Star Schema referential integrity
        prod_keys = {p["product_id"] for p in gold["dim_product"]}
        acct_keys = {a["account_id"] for a in gold["dim_account"]}
        date_keys = {d["date_key"] for d in gold["dim_date"]}

        for row in gold["fact_sales"]:
            self.assertIn(row["product_id"], prod_keys)
            self.assertIn(row["account_id"], acct_keys)
            self.assertIn(row["date_key"], date_keys)
            self.assertGreater(row["quantity"], 0)
            self.assertGreaterEqual(row["net_revenue"], 0.0)

        # Verify low-stock flag propagation in dim_product
        by_pid = {p["product_id"]: p for p in gold["dim_product"]}
        self.assertTrue(by_pid["PRD-1001"]["has_low_stock_alert"])
        self.assertEqual(by_pid["PRD-1001"]["total_stock_quantity"], 57)


if __name__ == "__main__":
    unittest.main()
