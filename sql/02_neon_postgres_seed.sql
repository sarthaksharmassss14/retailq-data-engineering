-- ==============================================================================
-- RetailQ: Neon Postgres Seed Data + Intentional DQ Test Rows
-- ==============================================================================
-- Idempotent seed script using ON CONFLICT DO UPDATE so it can be re-run safely.
-- Valid categories enforced in Silver DQ:
--   Electronics, Apparel, Home & Kitchen, Footwear, Beauty, Sports
-- ==============================================================================

-- ------------------------------------------------------------------------------
-- 1. Valid Product Catalog Rows
-- ------------------------------------------------------------------------------
INSERT INTO product_catalog (
    product_id, product_name, category, subcategory, brand,
    unit_price, supplier_name, launch_date, is_active, updated_at
) VALUES
('PRD-1001', 'AeroSound Wireless Headphones', 'Electronics', 'Audio', 'SoundPeak', 149.99, 'TechDistro Global', '2025-02-15', TRUE, '2026-11-01T10:00:00Z'),
('PRD-1002', 'UltraView 27" 4K Monitor', 'Electronics', 'Monitors', 'OptiCore', 379.00, 'TechDistro Global', '2025-05-10', TRUE, '2026-11-02T09:30:00Z'),
('PRD-1003', 'MechKey Pro Wireless Keyboard', 'Electronics', 'Accessories', 'KeyForge', 119.50, 'PeripheralHub', '2025-08-01', TRUE, '2026-11-03T11:15:00Z'),
('PRD-1004', 'CloudStride Running Shoes', 'Footwear', 'Running', 'StrideLab', 129.00, 'AthleticSupply Co', '2025-03-20', TRUE, '2026-11-04T08:45:00Z'),
('PRD-1005', 'TrailBlaze Waterproof Boots', 'Footwear', 'Outdoor', 'PeakGear', 165.00, 'AthleticSupply Co', '2025-09-12', TRUE, '2026-11-05T14:20:00Z'),
('PRD-1006', 'Merino Everyday Crew Sweater', 'Apparel', 'Knitwear', 'NorthThread', 89.00, 'TextilesDirect', '2025-10-01', TRUE, '2026-11-06T16:00:00Z'),
('PRD-1007', 'FlexFit Performance Joggers', 'Apparel', 'Activewear', 'StrideLab', 64.50, 'TextilesDirect', '2025-04-18', TRUE, '2026-11-07T12:10:00Z'),
('PRD-1008', 'BreezeWeave Linen Shirt', 'Apparel', 'Tops', 'NorthThread', 58.00, 'TextilesDirect', '2025-06-05', TRUE, '2026-11-08T10:05:00Z'),
('PRD-1009', 'BaristaPro Espresso Maker', 'Home & Kitchen', 'Coffee & Tea', 'BrewCraft', 299.00, 'HomeEssentials Ltd', '2025-01-25', TRUE, '2026-11-09T13:40:00Z'),
('PRD-1010', 'ChefMaster Cast Iron Dutch Oven', 'Home & Kitchen', 'Cookware', 'Hearthstone', 115.00, 'HomeEssentials Ltd', '2025-07-14', TRUE, '2026-11-10T15:30:00Z'),
('PRD-1011', 'PureAir HEPA Smart Purifier', 'Home & Kitchen', 'Appliances', 'CleanSpace', 189.99, 'HomeEssentials Ltd', '2025-11-01', TRUE, '2026-11-11T09:00:00Z'),
('PRD-1012', 'HydraGlow Vitamin C Serum', 'Beauty', 'Skincare', 'PureBotanics', 42.00, 'GlowWholesale', '2025-05-22', TRUE, '2026-11-12T11:25:00Z'),
('PRD-1013', 'VelvetMatte Lip Collection', 'Beauty', 'Cosmetics', 'PureBotanics', 34.00, 'GlowWholesale', '2025-08-19', TRUE, '2026-11-13T17:10:00Z'),
('PRD-1014', 'CarbonPro Pickleball Paddle', 'Sports', 'Racquet Sports', 'CourtEdge', 95.00, 'AthleticSupply Co', '2026-01-10', TRUE, '2026-11-14T10:50:00Z'),
('PRD-1015', 'Summit 40L Travel Backpack', 'Sports', 'Travel Gear', 'PeakGear', 135.00, 'AthleticSupply Co', '2025-12-03', TRUE, '2026-11-15T12:00:00Z')
ON CONFLICT (product_id) DO UPDATE SET
    product_name  = EXCLUDED.product_name,
    category      = EXCLUDED.category,
    subcategory   = EXCLUDED.subcategory,
    brand         = EXCLUDED.brand,
    unit_price    = EXCLUDED.unit_price,
    supplier_name = EXCLUDED.supplier_name,
    launch_date   = EXCLUDED.launch_date,
    is_active     = EXCLUDED.is_active,
    updated_at    = EXCLUDED.updated_at;

-- ------------------------------------------------------------------------------
-- 2. Intentional DQ Test Rows for `product_catalog` (caught & quarantined in Silver)
-- ------------------------------------------------------------------------------
INSERT INTO product_catalog (
    product_id, product_name, category, subcategory, brand,
    unit_price, supplier_name, launch_date, is_active, updated_at
) VALUES
-- DQ Case A: NULL product_name
('PRD-BAD-01', NULL, 'Electronics', 'Audio', 'SoundPeak', 59.99, 'TechDistro Global', '2026-02-01', TRUE, '2026-11-16T08:00:00Z'),
-- DQ Case B: Negative unit_price
('PRD-BAD-02', 'Faulty Price Cable', 'Electronics', 'Accessories', 'KeyForge', -19.99, 'PeripheralHub', '2026-02-05', TRUE, '2026-11-16T08:05:00Z'),
-- DQ Case C: Invalid category outside governed domain
('PRD-BAD-03', 'Mystery Promo Bundle', 'Unknown_Category', 'Misc', 'GenericBrand', 25.00, 'UnknownVendor', '2026-02-10', TRUE, '2026-11-16T08:10:00Z')
ON CONFLICT (product_id) DO UPDATE SET
    product_name  = EXCLUDED.product_name,
    category      = EXCLUDED.category,
    unit_price    = EXCLUDED.unit_price,
    updated_at    = EXCLUDED.updated_at;

-- ------------------------------------------------------------------------------
-- 3. Valid Inventory Rows (includes low-stock alerts where stock <= reorder_level)
-- ------------------------------------------------------------------------------
INSERT INTO inventory (
    inventory_id, product_id, store_id, stock_quantity,
    reorder_level, warehouse_location, last_stock_update
) VALUES
('INV-2001', 'PRD-1001', 'STR-NYC-01', 45, 20, 'Northeast-NJ', '2026-11-15T18:00:00Z'),
('INV-2002', 'PRD-1001', 'STR-LAX-01', 12, 15, 'West-CA', '2026-11-15T18:00:00Z'),       -- Low stock
('INV-2003', 'PRD-1002', 'STR-NYC-01', 18, 10, 'Northeast-NJ', '2026-11-15T18:00:00Z'),
('INV-2004', 'PRD-1003', 'STR-CHI-01', 60, 25, 'Midwest-IL', '2026-11-15T18:00:00Z'),
('INV-2005', 'PRD-1004', 'STR-LAX-01', 8, 20, 'West-CA', '2026-11-15T18:00:00Z'),        -- Low stock
('INV-2006', 'PRD-1005', 'STR-SEA-01', 32, 15, 'PacificNW-WA', '2026-11-15T18:00:00Z'),
('INV-2007', 'PRD-1006', 'STR-NYC-01', 55, 20, 'Northeast-NJ', '2026-11-15T18:00:00Z'),
('INV-2008', 'PRD-1007', 'STR-DAL-01', 0, 15, 'South-TX', '2026-11-15T18:00:00Z'),       -- Out of stock
('INV-2009', 'PRD-1008', 'STR-MIA-01', 40, 15, 'Southeast-FL', '2026-11-15T18:00:00Z'),
('INV-2010', 'PRD-1009', 'STR-CHI-01', 14, 15, 'Midwest-IL', '2026-11-15T18:00:00Z'),   -- Low stock
('INV-2011', 'PRD-1010', 'STR-DAL-01', 27, 10, 'South-TX', '2026-11-15T18:00:00Z'),
('INV-2012', 'PRD-1011', 'STR-SEA-01', 22, 12, 'PacificNW-WA', '2026-11-15T18:00:00Z'),
('INV-2013', 'PRD-1012', 'STR-MIA-01', 90, 30, 'Southeast-FL', '2026-11-15T18:00:00Z'),
('INV-2014', 'PRD-1013', 'STR-LAX-01', 5, 20, 'West-CA', '2026-11-15T18:00:00Z'),        -- Low stock
('INV-2015', 'PRD-1014', 'STR-DAL-01', 34, 15, 'South-TX', '2026-11-15T18:00:00Z'),
('INV-2016', 'PRD-1015', 'STR-NYC-01', 19, 15, 'Northeast-NJ', '2026-11-15T18:00:00Z')
ON CONFLICT (inventory_id) DO UPDATE SET
    product_id         = EXCLUDED.product_id,
    store_id           = EXCLUDED.store_id,
    stock_quantity     = EXCLUDED.stock_quantity,
    reorder_level      = EXCLUDED.reorder_level,
    warehouse_location = EXCLUDED.warehouse_location,
    last_stock_update  = EXCLUDED.last_stock_update;

-- ------------------------------------------------------------------------------
-- 4. Intentional DQ Test Rows for `inventory` (caught & quarantined in Silver)
-- ------------------------------------------------------------------------------
INSERT INTO inventory (
    inventory_id, product_id, store_id, stock_quantity,
    reorder_level, warehouse_location, last_stock_update
) VALUES
-- DQ Case D: NULL product_id foreign key
('INV-BAD-01', NULL, 'STR-NYC-01', 10, 5, 'Northeast-NJ', '2026-11-16T08:15:00Z'),
-- DQ Case E: Negative stock_quantity
('INV-BAD-02', 'PRD-1002', 'STR-CHI-01', -7, 10, 'Midwest-IL', '2026-11-16T08:20:00Z'),
-- DQ Case F: NULL store_id
('INV-BAD-03', 'PRD-1003', NULL, 15, 10, 'Midwest-IL', '2026-11-16T08:25:00Z')
ON CONFLICT (inventory_id) DO UPDATE SET
    product_id         = EXCLUDED.product_id,
    store_id           = EXCLUDED.store_id,
    stock_quantity     = EXCLUDED.stock_quantity,
    last_stock_update  = EXCLUDED.last_stock_update;
